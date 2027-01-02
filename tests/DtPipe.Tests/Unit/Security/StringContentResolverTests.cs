using DtPipe.Cli.Expressions;
using DtPipe.Cli.Security;
using DtPipe.Core.Expressions;
using DtPipe.Core.Security;
using Xunit;
using Xunit.Sdk;

namespace DtPipe.Tests.Unit.Security;

public class DefaultStringContentResolverTests : IAsyncLifetime
{
    private string? _tempFile;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public ValueTask DisposeAsync()
    {
        if (_tempFile != null && File.Exists(_tempFile))
            File.Delete(_tempFile);
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task PlainString_Passthrough()
    {
        var result = await DefaultStringContentResolver.Instance.ResolveAsync("SELECT 1");
        Assert.Equal("SELECT 1", result);
    }

    [Fact]
    public async Task Null_ReturnsNull()
    {
        var result = await DefaultStringContentResolver.Instance.ResolveAsync(null);
        Assert.Null(result);
    }

    [Fact]
    public async Task AtFile_LoadsContent()
    {
        _tempFile = Path.GetTempFileName();
        await File.WriteAllTextAsync(_tempFile, "SELECT 42");
        var result = await DefaultStringContentResolver.Instance.ResolveAsync($"@{_tempFile}");
        Assert.Equal("SELECT 42", result);
    }

    [Fact]
    public async Task EnvVar_Substitutes()
    {
        Environment.SetEnvironmentVariable("DTPIPE_TEST_REGION", "eu-west-1");
        try
        {
            var result = await DefaultStringContentResolver.Instance.ResolveAsync("SET region='${{DTPIPE_TEST_REGION}}'");
            Assert.Equal("SET region='eu-west-1'", result);
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_TEST_REGION", null);
        }
    }

    [Fact]
    public async Task EnvVar_Missing_Is_Refused_By_Name()
    {
        Environment.SetEnvironmentVariable("DTPIPE_TEST_MISSING_VAR", null);
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            DefaultStringContentResolver.Instance.ResolveAsync("SET k='${{DTPIPE_TEST_MISSING_VAR}}'"));
        Assert.Contains("${{DTPIPE_TEST_MISSING_VAR}}", refused.Message);
    }

    [Fact]
    public async Task KeyringPrefix_PassesThrough()
    {
        // Core resolver has no SecretsManager — keyring:// standalone is returned as-is
        var result = await DefaultStringContentResolver.Instance.ResolveAsync("keyring://my-secret");
        Assert.Equal("keyring://my-secret", result);
    }

    [Fact]
    public async Task KeyringInline_Is_Refused_Where_There_Is_No_Keyring()
    {
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            DefaultStringContentResolver.Instance.ResolveAsync("SET k='${{keyring://my-key}}'"));
        Assert.Contains("${{keyring://my-key}}", refused.Message);
    }

    [Fact]
    public async Task AtFile_WithEnvVar_InContent_BothResolved()
    {
        _tempFile = Path.GetTempFileName();
        await File.WriteAllTextAsync(_tempFile, "SET region='${{DTPIPE_TEST_FILE_REGION}}'");
        Environment.SetEnvironmentVariable("DTPIPE_TEST_FILE_REGION", "us-east-1");
        try
        {
            var result = await DefaultStringContentResolver.Instance.ResolveAsync($"@{_tempFile}");
            Assert.Equal("SET region='us-east-1'", result);
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_TEST_FILE_REGION", null);
        }
    }
}

public class CompositeStringContentResolverTests : IAsyncLifetime
{
    private readonly InMemorySecretsManager _secretsManager = new();
    private readonly CompositeStringContentResolver _resolver;
    private string? _tempFile;

    public CompositeStringContentResolverTests()
    {
        var interpolators = new IStringInterpolator[]
        {
            new EnvVarInterpolator(),
            new KeyringInterpolator(_secretsManager),
            new DtPipe.Cli.Incremental.CursorInterpolator()
        };
        _resolver = new CompositeStringContentResolver(interpolators);
    }

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public ValueTask DisposeAsync()
    {
        if (_tempFile != null && File.Exists(_tempFile))
            File.Delete(_tempFile);
        return ValueTask.CompletedTask;
    }

    [Fact]
    public async Task PlainString_Passthrough()
    {
        var result = await _resolver.ResolveAsync("SELECT 1");
        Assert.Equal("SELECT 1", result);
    }

    [Fact]
    public async Task AtFile_StillWorks()
    {
        _tempFile = Path.GetTempFileName();
        await File.WriteAllTextAsync(_tempFile, "LOAD json");
        var result = await _resolver.ResolveAsync($"@{_tempFile}");
        Assert.Equal("LOAD json", result);
    }

    [Fact]
    public async Task EnvVar_Substitutes()
    {
        Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_REGION", "ap-southeast-1");
        try
        {
            var result = await _resolver.ResolveAsync("SET r='${{DTPIPE_CLI_TEST_REGION}}'");
            Assert.Equal("SET r='ap-southeast-1'", result);
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_REGION", null);
        }
    }

    [Fact]
    public async Task EnvVar_Missing_Is_Refused_By_Name()
    {
        Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_MISSING", null);
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => _resolver.ResolveAsync("SET k='${{DTPIPE_CLI_TEST_MISSING}}'"));
        Assert.Contains("${{DTPIPE_CLI_TEST_MISSING}} names an environment variable that is not set", refused.Message);
    }

    [Theory]
    [InlineData("keyring://no-such-alias", "the keyring does not hold")]
    [InlineData("vault://no-such-scheme", "nothing here resolves")]
    public async Task A_Reference_Nothing_Resolves_Is_Refused_By_Name(string expression, string why)
    {
        var refused = await Assert.ThrowsAsync<InvalidOperationException>(() => _resolver.ResolveAsync("SET k='${{" + expression + "}}'"));
        Assert.Contains("${{" + expression + "}}", refused.Message);
        Assert.Contains(why, refused.Message);
    }

    [Fact]
    public async Task A_Whole_Value_That_Spells_A_Variable_Is_That_Text()
    {
        Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_TABLE", "csv:elsewhere.csv");
        try
        {
            Assert.Equal("DTPIPE_CLI_TEST_TABLE", await _resolver.ResolveAsync("DTPIPE_CLI_TEST_TABLE"));
            using (LaunchValues.Arm(new Dictionary<string, string> { ["REGION"] = "EU" }))
                Assert.Equal("REGION", await _resolver.ResolveAsync("REGION"));
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_TABLE", null);
        }
    }

    [Fact]
    public async Task EnvVar_Set_To_Nothing_Is_Set()
    {
        Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_EMPTY", "");
        try
        {
            Assert.Equal("SET k=''", await _resolver.ResolveAsync("SET k='${{DTPIPE_CLI_TEST_EMPTY}}'"));
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_EMPTY", null);
        }
    }

    [Fact]
    public async Task KeyringStandalone_Resolves()
    {
        _secretsManager.SetSecret("test-duck-init-standalone", "LOAD json;");
        try
        {
            var result = await _resolver.ResolveAsync("keyring://test-duck-init-standalone");
            Assert.Equal("LOAD json;", result);
        }
        finally
        {
            _secretsManager.DeleteSecret("test-duck-init-standalone");
        }
    }

    [Fact]
    public async Task KeyringInline_SubstitutedInString()
    {
        _secretsManager.SetSecret("test-duck-init-inline-key", "AKIAIOSFODNN7EXAMPLE");
        try
        {
            var result = await _resolver.ResolveAsync("SET s3_key='${{keyring://test-duck-init-inline-key}}'");
            Assert.Equal("SET s3_key='AKIAIOSFODNN7EXAMPLE'", result);
        }
        finally
        {
            _secretsManager.DeleteSecret("test-duck-init-inline-key");
        }
    }

    [Fact]
    public async Task KeyringAndEnvVar_BothResolved()
    {
        _secretsManager.SetSecret("test-duck-init-region-key", "eu-west-1");
        Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_ACCESS_KEY", "MY_KEY");
        try
        {
            var input = "LOAD httpfs; SET region='${{keyring://test-duck-init-region-key}}'; SET key='${{DTPIPE_CLI_TEST_ACCESS_KEY}}';";
            var result = await _resolver.ResolveAsync(input);
            Assert.Equal("LOAD httpfs; SET region='eu-west-1'; SET key='MY_KEY';", result);
        }
        finally
        {
            _secretsManager.DeleteSecret("test-duck-init-region-key");
            Environment.SetEnvironmentVariable("DTPIPE_CLI_TEST_ACCESS_KEY", null);
        }
    }

    [Fact]
    public async Task KeyringValue_WithEnvVar_BothResolved()
    {
        _secretsManager.SetSecret("test-duck-init-template", "LOAD httpfs; SET region='${{DTPIPE_CLI_REGION_FROM_KEYRING}}';");
        Environment.SetEnvironmentVariable("DTPIPE_CLI_REGION_FROM_KEYRING", "us-east-1");
        try
        {
            var result = await _resolver.ResolveAsync("keyring://test-duck-init-template");
            Assert.Equal("LOAD httpfs; SET region='us-east-1';", result);
        }
        finally
        {
            _secretsManager.DeleteSecret("test-duck-init-template");
            Environment.SetEnvironmentVariable("DTPIPE_CLI_REGION_FROM_KEYRING", null);
        }
    }

    [Fact]
    public async Task CursorInline_FileExists_SubstitutesValue()
    {
        var path = Path.Combine(Path.GetTempPath(), "test_cursor_" + Guid.NewGuid().ToString("N") + ".sync");
        try
        {
            var cursor = new DtPipe.Core.Cursor.CursorValue("updated_at", "2026-06-16T12:00:00Z", DtPipe.Core.Cursor.CursorType.DateTime);
            var meta = new DtPipe.Core.Cursor.CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 100, "success");
            DtPipe.Adapters.Shared.Cursor.CursorStateStore.Save(path, cursor, meta);

            var input = "SELECT * FROM orders WHERE updated_at >= '${{cursor://" + path + "}}'";
            var result = await _resolver.ResolveAsync(input);
            Assert.Equal("SELECT * FROM orders WHERE updated_at >= '2026-06-16T12:00:00Z'", result);
        }
        finally
        {
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Fact]
    public async Task CursorInline_FileNotExists_SubstitutesDefault()
    {
        var path = Path.Combine(Path.GetTempPath(), "nonexistent_" + Guid.NewGuid().ToString("N") + ".sync");
        var input = "SELECT * FROM orders WHERE updated_at >= '${{cursor://" + path + "|1970-01-01}}'";
        var result = await _resolver.ResolveAsync(input);
        Assert.Equal("SELECT * FROM orders WHERE updated_at >= '1970-01-01'", result);
    }

    /// <summary>
    /// Read as an empty text, a token with nowhere to start from selected no row, so the run kept no value and the next one selected
    /// none either, in code 0. An empty start is one its author writes.
    /// </summary>
    [Theory]
    [InlineData("", "names no state file")]
    [InlineData("nonexistent.sync", "'nonexistent.sync' keeps none")]
    public async Task A_Cursor_Token_With_Nowhere_To_Start_From_Is_Refused(string path, string said)
    {
        var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => _resolver.ResolveAsync("id > '${{cursor://" + path + "}}'"));

        Assert.Contains(said, refusal.Message);
        Assert.Contains("${{cursor://FILE|VALUE}}", refusal.Message);
        Assert.Contains("--cursor-from", refusal.Message);
        Assert.Equal("id > ''", await _resolver.ResolveAsync("id > '${{cursor://" + path + "|}}'"));
        using (DtPipe.Cli.Incremental.CursorOverride.Arm("4"))
            Assert.Equal("id > '4'", await _resolver.ResolveAsync("id > '${{cursor://" + path + "}}'"));
    }

    [Fact]
    public async Task CursorInline_MixedWithEnvVar_BothResolved()
    {
        var path = Path.Combine(Path.GetTempPath(), "test_mixed_" + Guid.NewGuid().ToString("N") + ".sync");
        Environment.SetEnvironmentVariable("DTPIPE_TEST_RESOLVER_VAR", "my_table");
        try
        {
            var cursor = new DtPipe.Core.Cursor.CursorValue("id", "500", DtPipe.Core.Cursor.CursorType.Integer);
            var meta = new DtPipe.Core.Cursor.CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 100, "success");
            DtPipe.Adapters.Shared.Cursor.CursorStateStore.Save(path, cursor, meta);

            var input = "SELECT * FROM ${{DTPIPE_TEST_RESOLVER_VAR}} WHERE id > ${{cursor://" + path + "}}";
            var result = await _resolver.ResolveAsync(input);
            Assert.Equal("SELECT * FROM my_table WHERE id > 500", result);
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_TEST_RESOLVER_VAR", null);
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Fact]
    public async Task A_Host_Variable_Is_Never_Read_Inside_An_Edges_Only_Run()
    {
        const string name = "DTPIPE_TEST_EDGES_ONLY_VAR";
        Environment.SetEnvironmentVariable(name, "host-secret");
        _secretsManager.SetSecret("edges-only-alias", "keyring-secret");
        try
        {
            using (DtPipe.Cli.Expressions.EdgesOnlyScope.Arm())
            {
                var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => _resolver.ResolveAsync("x=${{" + name + "}}"));
                Assert.Equal(DtPipe.Cli.Expressions.EdgesOnlyScope.VariableRefusal(name), refusal.Message);
                Assert.Equal(name, await _resolver.ResolveAsync(name));
                Assert.Equal("keyring://edges-only-alias", await _resolver.ResolveAsync("keyring://edges-only-alias"));
                Assert.Equal("7", await _resolver.ResolveAsync("${{cursor://|7}}"));
                var file = await Assert.ThrowsAsync<InvalidOperationException>(() => _resolver.ResolveAsync("${{cursor://state.json|7}}"));
                Assert.Equal(DtPipe.Cli.Expressions.EdgesOnlyScope.FileRefusal, file.Message);
            }

            Assert.Equal("x=host-secret", await _resolver.ResolveAsync("x=${{" + name + "}}"));
        }
        finally
        {
            Environment.SetEnvironmentVariable(name, null);
        }
    }

    [Fact]
    public async Task An_At_File_Is_Refused_Inside_An_Edges_Only_Run_And_Read_Outside_It()
    {
        var path = Path.Combine(Path.GetTempPath(), "edges_only_" + Guid.NewGuid().ToString("N") + ".txt");
        await File.WriteAllTextAsync(path, "secret", TestContext.Current.CancellationToken);
        try
        {
            using (DtPipe.Cli.Expressions.EdgesOnlyScope.Arm())
            {
                var refusal = await Assert.ThrowsAsync<InvalidOperationException>(() => _resolver.ResolveAsync("@" + path));
                Assert.Equal(DtPipe.Cli.Expressions.EdgesOnlyScope.FileRefusal, refusal.Message);
            }

            Assert.Equal("secret", await _resolver.ResolveAsync("@" + path));
        }
        finally
        {
            File.Delete(path);
        }
    }
}
