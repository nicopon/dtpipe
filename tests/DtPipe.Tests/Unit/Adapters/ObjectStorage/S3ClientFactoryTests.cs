using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Runtime;
using DtPipe.Adapters.S3;
using DtPipe.Core.Expressions;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.ObjectStorage;

public class S3ClientFactoryTests
{
    [Fact]
    public void An_Endpoint_Is_The_Service_Url_Addressed_By_Path()
    {
        var config = S3ClientFactory.BuildConfig(new S3ReaderOptions { Endpoint = "http://127.0.0.1:9000" });

        Assert.Equal("http://127.0.0.1:9000/", config.ServiceURL);
        Assert.True(config.ForcePathStyle);
        Assert.Equal("us-east-1", config.AuthenticationRegion);
    }

    [Fact]
    public void An_Endpoint_Without_A_Scheme_Is_Reached_Over_Tls_And_Signs_For_The_Given_Region()
    {
        var config = S3ClientFactory.BuildConfig(new S3WriterOptions { Endpoint = "minio.local:9000", Region = "eu-west-3" });

        Assert.Equal("https://minio.local:9000/", config.ServiceURL);
        Assert.Equal("eu-west-3", config.AuthenticationRegion);
    }

    [Fact]
    public void Without_An_Endpoint_The_Region_Is_The_Aws_Region_Addressed_By_Virtual_Host()
    {
        var config = S3ClientFactory.BuildConfig(new S3ReaderOptions { Region = "eu-west-1" });

        Assert.Equal("eu-west-1", config.RegionEndpoint.SystemName);
        Assert.Null(config.ServiceURL);
        Assert.False(config.ForcePathStyle);
    }

    [Theory]
    [InlineData("path", null, true)]
    [InlineData("PATH", null, true)]
    [InlineData("vhost", "http://127.0.0.1:9000", false)]
    public void The_Url_Style_Chooses_The_Addressing(string style, string? endpoint, bool pathStyle)
    {
        var config = S3ClientFactory.BuildConfig(
            new S3ReaderOptions { UrlStyle = style, Endpoint = endpoint, Region = "eu-west-1" });

        Assert.Equal(pathStyle, config.ForcePathStyle);
    }

    [Fact]
    public void An_Unknown_Url_Style_Is_Refused()
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => S3ClientFactory.BuildConfig(new S3ReaderOptions { UrlStyle = "virtual", Region = "eu-west-1" }));

        Assert.Contains("--s3-url-style", ex.Message);
    }

    [Theory]
    [InlineData("ftp://host")]
    [InlineData("http://user:SENTINEL@host:9000")]
    [InlineData("user:SENTINEL@host:9000")]
    [InlineData("SENTINEL@host:9000")]
    [InlineData("http://SENTINEL@host:9000")]
    public void An_Endpoint_That_Is_Not_An_Http_Address_Without_Credentials_Is_Refused_Redacted(string endpoint)
    {
        var ex = Assert.Throws<InvalidOperationException>(
            () => S3ClientFactory.BuildConfig(new S3ReaderOptions { Endpoint = endpoint }));

        Assert.Contains("--s3-endpoint", ex.Message);
        Assert.DoesNotContain("SENTINEL", ex.Message);
    }

    [Fact]
    public void Checksums_And_Timeouts_Are_The_Same_With_And_Without_An_Endpoint()
    {
        foreach (var options in new[]
        {
            new S3ReaderOptions { Region = "eu-west-1" },
            new S3ReaderOptions { Endpoint = "http://127.0.0.1:9000" },
        })
        {
            var config = S3ClientFactory.BuildConfig(options);

            Assert.Equal(RequestChecksumCalculation.WHEN_REQUIRED, config.RequestChecksumCalculation);
            Assert.Equal(ResponseChecksumValidation.WHEN_REQUIRED, config.ResponseChecksumValidation);
            Assert.Equal(S3ClientFactory.RequestTimeout, config.Timeout);
        }
    }

    [Fact]
    public void A_Key_Pair_Is_Used_As_Given_With_Its_Session_Token()
    {
        var basic = S3ClientFactory.BuildCredentials(new S3ReaderOptions { AccessKey = "id", SecretKey = "secret" });
        var session = S3ClientFactory.BuildCredentials(
            new S3ReaderOptions { AccessKey = "id", SecretKey = "secret", SessionToken = "token" });

        Assert.IsType<BasicAWSCredentials>(basic);
        Assert.Equal(("id", "secret", ""), Immutable(basic!));
        Assert.IsType<SessionAWSCredentials>(session);
        Assert.Equal(("id", "secret", "token"), Immutable(session!));
    }

    [Fact]
    public void Without_Keys_The_Default_Chain_Applies()
        => Assert.Null(S3ClientFactory.BuildCredentials(new S3ReaderOptions()));

    [Theory]
    [InlineData("id", null, null)]
    [InlineData(null, "secret", null)]
    [InlineData(null, null, "token")]
    public void Half_A_Key_Pair_Or_A_Lone_Token_Is_Refused(string? access, string? secret, string? token)
    {
        var ex = Assert.Throws<InvalidOperationException>(() => S3ClientFactory.BuildCredentials(
            new S3ReaderOptions { AccessKey = access, SecretKey = secret, SessionToken = token }));

        Assert.Contains("--s3-access-key", ex.Message);
    }

    [Fact]
    public void The_Redactor_Masks_Every_Credential_Wherever_It_Appears()
    {
        var resolved = S3ClientFactory.Resolve(new S3ReaderOptions
        {
            Endpoint = "http://127.0.0.1:9000",
            AccessKey = "ACCESS_SENTINEL",
            SecretKey = "SECRET_SENTINEL",
            SessionToken = "TOKEN_SENTINEL",
        });

        var text = resolved.Redact("ACCESS_SENTINEL signed with SECRET_SENTINEL under TOKEN_SENTINEL.");

        Assert.Equal("*** signed with *** under ***.", text);
    }

    // Stands for the host's resolver: ${{name}} becomes its value.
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
        var resolver = new MapResolver(new()
        {
            ["endpoint"] = "http://127.0.0.1:9000",
            ["access"] = "ACCESS_RESOLVED",
            ["secret"] = "SECRET_RESOLVED",
            ["token"] = "TOKEN_RESOLVED",
        });
        var options = new S3ReaderOptions
        {
            Endpoint = "${{endpoint}}",
            AccessKey = "${{access}}",
            SecretKey = "${{secret}}",
            SessionToken = "${{token}}",
        };

        var resolved = S3ClientFactory.ResolveReferences(options, resolver);

        Assert.Equal(("ACCESS_RESOLVED", "SECRET_RESOLVED", "TOKEN_RESOLVED"), Immutable(S3ClientFactory.BuildCredentials(resolved)!));
        Assert.Equal("http://127.0.0.1:9000/", S3ClientFactory.BuildConfig(resolved).ServiceURL);
        Assert.Equal("*** and ***", S3ClientFactory.Resolve(options, resolver).Redact("SECRET_RESOLVED and TOKEN_RESOLVED"));
        Assert.Equal("${{secret}}", options.SecretKey);
    }

    private static (string, string, string) Immutable(AWSCredentials credentials)
    {
        var keys = credentials.GetCredentials();
        return (keys.AccessKey, keys.SecretKey, keys.Token ?? "");
    }
}
