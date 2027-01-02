using DtPipe.Configuration;
using DtPipe.Cli.Infrastructure;
using DtPipe.Cli.Pipeline;
using DtPipe.Core.Abstractions;
using AwesomeAssertions;
using Xunit;

namespace DtPipe.Tests.Unit.Configuration;

public class JobFileParserTests
{
    /// <summary>A key nothing reads any more is refused with what replaces it, never skipped: the job would run and not save.</summary>
    [Theory]
    [InlineData("  provider-options:\n    csv-reader:\n      schema-save: people\n")]
    [InlineData("  schema-save: people\n")]
    public void A_Retired_Key_Is_Refused_By_Name(string lines)
    {
        var read = () => JobFileParser.ParseContent("people:\n  input: csv:a.csv\n  output: csv:b.csv\n" + lines);

        read.Should().Throw<InvalidOperationException>().WithMessage("*'people'*schema-save*does not exist any more*--contract-save*");
    }

    /// <summary>
    /// A step the loader cannot name would leave the job, and the rows would go out as they came, in code 0: it is refused, a job
    /// read as written included.
    /// </summary>
    [Theory]
    [InlineData("    - mappings: { email: '' }\n", 4)]
    [InlineData("    - type: null\n      mappings: { id: ~ }\n    - type:\n      mappings: { email: '' }\n", 6)]
    [InlineData("    - type: null\n      mappings: { id: ~ }\n    -\n", 6)]
    [InlineData("    - mask\n", 4)]
    public void A_Step_That_Names_No_Type_Is_Refused_By_Its_Branch_And_Line(string steps, int line)
    {
        foreach (var interpolate in new[] { true, false })
        {
            var read = () => JobFileParser.ParseContent("people:\n  input: csv:a.csv\n  transformers:\n" + steps + "  output: csv:b.csv\n", interpolate: interpolate);

            read.Should().Throw<InvalidOperationException>().WithMessage($"Branch 'people' holds a step that names no type*'- type: *(at line {line}, *");
        }
    }

    [Fact]
    public void Parse_ShouldSucceed_WhenQueryIsMissing()
    {
        // Arrange
        var yaml = @"main:
  input: dummy.csv
  output: dummy.parquet
";
        var tempFile = Path.GetTempFileName();
        File.WriteAllText(tempFile, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse(tempFile);
            var job = jobs["main"];

            // Assert
            job.Input.Should().Be("dummy.csv");
        }
        finally
        {
            if (File.Exists(tempFile)) File.Delete(tempFile);
        }
    }

    [Fact]
    public void Parse_ShouldSucceed_EvenWhenInputIsMissing()
    {
        // Arrange: Partial job (template)
        var yaml = @"main:
  output: dummy.parquet
";
        var tempFile = Path.GetTempFileName();
        File.WriteAllText(tempFile, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse(tempFile);
            var job = jobs["main"];

            // Assert
            job.Input.Should().BeNull();
            job.Output.Should().Be("dummy.parquet");
        }
        finally
        {
            if (File.Exists(tempFile)) File.Delete(tempFile);
        }
    }

    /// <summary>
    /// A key this loader does not know is refused. This fixture itself carried one for a cycle —
    /// 'sql:' at branch level, where the query belongs under 'provider-options' — and the dropped
    /// key went unnoticed because the assertions only looked at 'from' and 'ref'.
    /// </summary>
    [Fact]
    public void Parse_ShouldRefuse_AKeyItDoesNotKnow()
    {
        var act = () => JobFileParser.ParseContent(@"
joined:
  sql: SELECT 1
  from: p
");
        act.Should().Throw<InvalidOperationException>().WithMessage("*sql*");
    }

    /// <summary>
    /// The described refusal belongs to <see cref="JobFileParser.ParseContent"/>, not to the file
    /// entry point above it: 'dry-run' and 'get-dag-topology' reach the parser through the string
    /// path, and while the unwrap sat on the file path they answered an unknown key with the bare
    /// property name. Asserting it here is what keeps the two entry points from drifting apart.
    /// </summary>
    [Fact]
    public void Unknown_Key_Is_Named_With_Its_Line_On_The_String_Path()
    {
        var yaml = "main:\n  input: in.csv\n  providers:\n    csv:\n      separator: ';'\n  output: out.csv\n";

        var ex = Assert.Throws<InvalidOperationException>(() => JobFileParser.ParseContent(yaml));

        ex.Message.Should().Contain("providers");
        ex.Message.Should().Contain("line 3");
        ex.Message.Should().Contain("provider-options");   // the legal key it was mistaken for
        ex.Message.Should().Contain("^");                  // the caret under the offending column
    }

    [Fact]
    public void A_Parameter_Its_Branch_Does_Not_Declare_Is_Refused_When_The_Job_Loads()
    {
        var yaml = "main:\n  input: in.csv\n  output: out_${{param://region}}.csv\n";

        var ex = Assert.Throws<InvalidOperationException>(() => JobFileParser.ParseContent(yaml));

        ex.Message.Should().Contain("${{param://region}}");
        ex.Message.Should().Contain("parameters:");
    }

    [Fact]
    public void A_Parameter_Only_Another_Branch_Declares_Is_Refused_When_The_Job_Loads()
    {
        // The loader resolves every token against the job's union: this refusal is what holds a token to its own branch.
        var yaml = "a:\n  input: in.csv\n  output: a_${{param://region}}.csv\n  parameters:\n    region: { type: enum, values: [EU, US], default: EU }\n"
            + "b:\n  input: in.csv\n  output: b_${{param://region}}.csv\n";

        foreach (var interpolate in new[] { true, false })
        {
            var ex = Assert.Throws<InvalidOperationException>(() => JobFileParser.ParseContent(yaml, interpolate: interpolate));
            ex.Message.Should().Contain("'b'");
            ex.Message.Should().Contain("declares no parameter 'region'");
        }
    }

    [Fact]
    public void Log_Path_Is_Refused_With_Where_The_Log_Lives()
    {
        var yaml = "main:\n  input: in.csv\n  output: out.csv\n  log-path: run.log\n";

        var ex = Assert.Throws<InvalidOperationException>(() => JobFileParser.ParseContent(yaml));

        ex.Message.Should().Contain("log-path");
        ex.Message.Should().Contain("line 4");
        ex.Message.Should().Contain("--log");
    }

    [Fact]
    public void Parse_ShouldHandleMultiBranchDag()
    {
        // Arrange
        var yaml = @"
p:
  input: data.parquet
c:
  input: data.csv
joined:
  provider-options:
    sql:
      query: SELECT * FROM p JOIN c ON p.id = c.id
  from: p
  ref: [c]
";
        var tempFile = Path.GetTempFileName();
        File.WriteAllText(tempFile, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse(tempFile);

            // Assert
            jobs.Should().HaveCount(3);
            jobs["p"].Input.Should().Be("data.parquet");
            jobs["joined"].From.Should().Be("p");
            jobs["joined"].Ref.Should().Contain("c");
        }
        finally
        {
            if (File.Exists(tempFile)) File.Delete(tempFile);
        }
    }

    [Fact]
    public void Parse_ShouldInterpolateEnvironmentVariables()
    {
        // Arrange
        Environment.SetEnvironmentVariable("DTPIPE_TEST_ENV_VAR", "my-env-value");
        var yaml = @"main:
  input: ${{DTPIPE_TEST_ENV_VAR}}
  output: dummy.parquet
";
        var tempFile = Path.GetTempFileName();
        File.WriteAllText(tempFile, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse(tempFile);
            var job = jobs["main"];

            // Assert
            job.Input.Should().Be("my-env-value");
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_TEST_ENV_VAR", null);
            if (File.Exists(tempFile)) File.Delete(tempFile);
        }
    }

    [Fact]
    public void Parse_ShouldInterpolateKeyringSecrets()
    {
        // Arrange
        var secretsManager = new DtPipe.Cli.Security.InMemorySecretsManager();
        secretsManager.SetSecret("test-secret", "my-secret-value");

        var yaml = @"main:
  input: ${{keyring://test-secret}}
  output: dummy.parquet
";
        var tempFile = Path.GetTempFileName();
        File.WriteAllText(tempFile, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse(tempFile, secretsManager);
            var job = jobs["main"];

            // Assert
            job.Input.Should().Be("my-secret-value");
        }
        finally
        {
            if (File.Exists(tempFile)) File.Delete(tempFile);
        }
    }

    [Fact]
    public void Parse_ShouldInterpolateCursorExpression()
    {
        // Arrange
        var path = Path.Combine(Path.GetTempPath(), "test_yaml_cursor_" + Guid.NewGuid().ToString("N") + ".sync").Replace("\\", "/");
        var cursor = new DtPipe.Core.Cursor.CursorValue("updated_at", "2026-06-16T12:00:00Z", DtPipe.Core.Cursor.CursorType.DateTime);
        var meta = new DtPipe.Core.Cursor.CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 100, "success");
        DtPipe.Adapters.Shared.Cursor.CursorStateStore.Save(path, cursor, meta);

        var yaml = $@"main:
  input: select * from t where updated_at >= '${{{{cursor://{path}|1970-01-01}}}}'
  output: dummy.parquet
";
        var tempFile = Path.GetTempFileName();
        File.WriteAllText(tempFile, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse(tempFile, null);
            var job = jobs["main"];

            // Assert
            job.Input.Should().Be("select * from t where updated_at >= '2026-06-16T12:00:00Z'");
        }
        finally
        {
            if (File.Exists(tempFile)) File.Delete(tempFile);
            if (File.Exists(path)) File.Delete(path);
        }
    }

    [Fact]
    public void A_Token_Reads_The_Entry_Of_The_Key_The_Branch_That_Keeps_Its_File_Takes_In_The_Run()
    {
        var dir = Path.Combine(Path.GetTempPath(), "dtpipe-keyed-" + Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(dir);
        try
        {
            var state = Path.Combine(dir, "state.json");
            var meta = new DtPipe.Core.Cursor.CursorRunMetadata(DateTime.UtcNow, DateTime.UtcNow, 1, "success");
            var since = new Dictionary<string, string> { ["since"] = "2026-01-01" };
            foreach (var (region, value) in new[] { ("EU", "4"), ("US", "7") })
                DtPipe.Adapters.Shared.Cursor.CursorStateStore.Save(
                    state, new DtPipe.Core.Cursor.CursorValue("id", value, DtPipe.Core.Cursor.CursorType.Integer), meta, since,
                    new Dictionary<string, string> { ["region"] = region });
            // The token stands in the branch above the one that keeps the cursor: the key is the one of the branch below.
            var job = $$$"""
                orders:
                  input: "duck::memory:"
                  provider-options:
                    duck-reader:
                      query: SELECT * FROM t WHERE region = '${{param://region}}' AND id > ${{cursor://{{{state}}}|-1}}
                  parameters:
                    region: { type: enum, values: [EU, US], default: EU, cursor: per-value }
                load:
                  from: orders
                  output: csv:{{{dir}}}/out-${{param://since}}.csv
                  cursor: id
                  state: {{{state}}}
                  parameters:
                    since: { type: date, default: 2026-01-01 }
                """;

            Dictionary<string, DtPipe.Core.Models.JobDefinition> jobs;
            using (DtPipe.Cli.Expressions.ParameterOverride.Arm(new Dictionary<string, string> { ["region"] = "US" }))
                jobs = JobFileParser.ParseContent(job);

            jobs["orders"].ProviderOptions!["duck-reader"]["query"].Should().Be("SELECT * FROM t WHERE region = 'US' AND id > 7");
            DtPipe.Jobs.ParameterSets.Show(jobs["load"].CursorKey).Should().Be("region=US");
            DtPipe.Jobs.ParameterSets.Show(jobs["load"].ResolvedParameters).Should().Be("since=2026-01-01");
        }
        finally
        {
            Directory.Delete(dir, recursive: true);
        }
    }

    [Fact]
    public void Parse_ShouldNotBreakYaml_WhenInterpolatedValueContainsYamlSpecialCharacters()
    {
        // Arrange
        var secretsManager = new DtPipe.Cli.Security.InMemorySecretsManager();
        // A secret containing quotes, colons, and newlines that would normally break raw YAML parsing
        var complexSecret = "my:complex:string\nwith \"quotes\" and 'single' quotes and trailing: colon";
        secretsManager.SetSecret("complex-secret", complexSecret);

        var yaml = @"main:
  input: ${{keyring://complex-secret}}
  output: dummy.parquet
";
        var tempFile = Path.GetTempFileName();
        File.WriteAllText(tempFile, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse(tempFile, secretsManager);
            var job = jobs["main"];

            // Assert
            job.Input.Should().Be(complexSecret);
        }
        finally
        {
            if (File.Exists(tempFile)) File.Delete(tempFile);
        }
    }

    [Fact]
    public void Parse_ShouldInterpolateInsideTransformers()
    {
        // Arrange
        var secretsManager = new DtPipe.Cli.Security.InMemorySecretsManager();
        secretsManager.SetSecret("trans-secret", "secret-trans-val");
        Environment.SetEnvironmentVariable("DTPIPE_TEST_TRANS_ENV", "env-trans-val");

        var yaml = @"main:
  input: dummy.csv
  transformers:
    - type: compute
      mappings:
        Val: ${{DTPIPE_TEST_TRANS_ENV}}
      options:
        some_opt: ${{keyring://trans-secret}}
";
        var tempFile = Path.GetTempFileName();
        File.WriteAllText(tempFile, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse(tempFile, secretsManager);
            var job = jobs["main"];
            var config = job.Transformers.Should().ContainSingle().Subject;

            // Assert
            config.Mappings.Should().ContainKey("Val");
            config.Mappings["Val"].Should().Be("env-trans-val");

            config.Options.Should().ContainKey("some_opt");
            config.Options["some_opt"].Should().Be("secret-trans-val");
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_TEST_TRANS_ENV", null);
            if (File.Exists(tempFile)) File.Delete(tempFile);
        }
    }

    [Fact]
    public void Parse_ShouldSucceed_WhenUsingMemoryMappedFile()
    {
        // Arrange
        var yaml = @"main:
  input: memory-dummy.csv
  output: memory-dummy.parquet
";
        var jobName = "test-job-" + Guid.NewGuid().ToString("N");
        var tempPath = Path.Combine(Path.GetTempPath(), "dtpipe-job-" + jobName + ".yaml");
        File.WriteAllText(tempPath, yaml);

        try
        {
            // Act
            var jobs = JobFileParser.Parse($"memory://{jobName}");
            var job = jobs["main"];

            // Assert
            job.Input.Should().Be("memory-dummy.csv");
            job.Output.Should().Be("memory-dummy.parquet");
        }
        finally
        {
            if (File.Exists(tempPath)) File.Delete(tempPath);
        }
    }
}


[Collection("console-serial")]
public class YamlCliParityTests
{
    /// <summary>
    /// F8 — the YAML path and the CLI path must produce identical options objects.
    /// Drives ProviderConfigurationService both ways with stub csv contributors and
    /// compares the registered CsvReaderOptions / CsvWriterOptions.
    /// </summary>
    [Fact]
    public async Task Yaml_And_Cli_Produce_Identical_Options()
    {
        var registry = new DtPipe.Core.Options.OptionsRegistry();
        var contributors = YamlParityStubs.Build();

        // ── YAML path: provider-options dictionaries ──
        var yamlJob = new DtPipe.Core.Models.JobDefinition
        {
            Input = "in.csv",
            Output = "out.csv",
            ProviderOptions = new()
            {
                ["csv"] = new() { ["separator"] = ";", ["column-types"] = "Id:int32" },
                ["csv-writer"] = new() { ["separator"] = "|" }
            }
        };
        registry.BeginScope();
        var yamlStderr = CaptureStderr(() => new DtPipe.Cli.Services.ProviderConfigurationService(contributors, registry)
            .BindOptions(yamlJob, context: null));
        var yamlReader = registry.Get<DtPipe.Adapters.Csv.CsvReaderOptions>();
        var yamlWriter = registry.Get<DtPipe.Adapters.Csv.CsvWriterOptions>();
        yamlStderr.Should().NotContain("[dtpipe] Warning",
            "the shared 'csv:' key feeds both sides — reader-only keys must be skipped silently on the writer");

        // ── CLI path: stage-scoped args ──
        var cliJob = new DtPipe.Core.Models.JobDefinition { Input = "in.csv", Output = "out.csv" };
        var cliContext = new DtPipe.Cli.Pipeline.CliJobContext(
            ReaderArguments: new[] { "--csv-separator", ";", "--column-types", "Id:int32" },
            PipelineArguments: System.Array.Empty<string>(),
            WriterArguments: new[] { "-o", "out.csv", "--csv-separator", "|" },
            Arguments: System.Array.Empty<string>());
        registry.BeginScope();
        new DtPipe.Cli.Services.ProviderConfigurationService(contributors, registry)
            .BindOptions(cliJob, cliContext);
        var cliReader = registry.Get<DtPipe.Adapters.Csv.CsvReaderOptions>();
        var cliWriter = registry.Get<DtPipe.Adapters.Csv.CsvWriterOptions>();

        // ── Compare ──
        cliReader.Separator.Should().Be(yamlReader.Separator).And.Be(";");
        cliReader.ColumnTypes.Should().Be(yamlReader.ColumnTypes).And.Be("Id:int32");
        cliWriter.Separator.Should().Be(yamlWriter.Separator).And.Be("|");
        // Note: CsvWriterOptions has no ColumnTypes property at all — before the
        // shared-key silence rule, binding the block onto the writer warned on it.
    }

    private static string CaptureStderr(Action action)
    {
        var original = Console.Error;
        var captured = new StringWriter();
        Console.SetError(captured);
        try { action(); }
        finally { Console.SetError(original); }
        return captured.ToString();
    }

    private static class YamlParityStubs
    {
        public sealed class ReaderStubFactory : IStreamReaderFactory, ICliContributor
        {
            public string ComponentName => "csv";
            public string Category => "Readers";
            public Type OptionsType => typeof(DtPipe.Adapters.Csv.CsvReaderOptions);
            public bool CanHandle(string connectionString) => connectionString.EndsWith(".csv", StringComparison.OrdinalIgnoreCase);
            public IEnumerable<FlagDef> GetFlagDefs() => CliOptionBuilder.GenerateFlagDefsForType(OptionsType);
            public DtPipe.Core.Abstractions.IStreamReader Create(DtPipe.Core.Options.OptionsRegistry registry) => throw new NotSupportedException();
            public IEnumerable<Type> GetSupportedOptionTypes() => new[] { OptionsType };
            public bool RequiresQuery => false;
        }

        public sealed class WriterStubFactory : IDataWriterFactory, ICliContributor
        {
            public string ComponentName => "csv";
            public string Category => "Writers";
            public Type OptionsType => typeof(DtPipe.Adapters.Csv.CsvWriterOptions);
            public bool CanHandle(string connectionString) => connectionString.EndsWith(".csv", StringComparison.OrdinalIgnoreCase);
            public IEnumerable<FlagDef> GetFlagDefs() => CliOptionBuilder.GenerateFlagDefsForType(OptionsType);
            public DtPipe.Core.Abstractions.IDataWriter Create(DtPipe.Core.Options.OptionsRegistry registry) => throw new NotSupportedException();
            public IEnumerable<Type> GetSupportedOptionTypes() => new[] { OptionsType };
        }

        public static IEnumerable<ICliContributor> Build() => new ICliContributor[]
        {
            new ReaderStubFactory(),
            new WriterStubFactory(),
        };
    }
}

public class InterpolationUnificationTests
{
    /// <summary>F11 — YAML interpolation routes through the canonical resolver chain (env).</summary>
    [Fact]
    public void Env_Interpolation_Routes_Through_Resolver()
    {
        Environment.SetEnvironmentVariable("DTPIPE_TEST_INTERP_VAR", "resolved.csv");
        try
        {
            var yaml = "main:\n  input: ${{DTPIPE_TEST_INTERP_VAR}}\n  output: out.csv\n";
            var jobs = JobFileParser.ParseContent(yaml);
            Assert.Equal("resolved.csv", jobs["main"].Input);
        }
        finally
        {
            Environment.SetEnvironmentVariable("DTPIPE_TEST_INTERP_VAR", null);
        }
    }

    /// <summary>
    /// F11 — an unknown variable is refused in any text value, one the engine resolves again and one it takes as written alike.
    /// </summary>
    [Theory]
    [InlineData("  input: ${{DTPIPE_DEFINITELY_UNSET_VAR_42}}\n  output: out.csv\n")]
    [InlineData("  input: in.csv\n  output: sqlite:out.db\n  provider-options:\n    sqlite-writer:\n      table: ${{DTPIPE_DEFINITELY_UNSET_VAR_42}}\n")]
    public void Unknown_Var_Is_Refused_By_Name(string branch)
    {
        var refused = Assert.ThrowsAny<Exception>(() => JobFileParser.ParseContent("main:\n" + branch));
        Assert.Contains("${{DTPIPE_DEFINITELY_UNSET_VAR_42}} names an environment variable that is not set", refused.Message);
    }

    /// <summary>A job read as written (an export, the designer) keeps the reference: nothing is resolved, so nothing is refused.</summary>
    [Fact]
    public void Unknown_Var_Is_Kept_In_A_Job_Read_As_Written()
    {
        var jobs = JobFileParser.ParseContent("main:\n  input: ${{DTPIPE_DEFINITELY_UNSET_VAR_42}}\n  output: out.csv\n", interpolate: false);
        Assert.Equal("${{DTPIPE_DEFINITELY_UNSET_VAR_42}}", jobs["main"].Input);
    }
}
