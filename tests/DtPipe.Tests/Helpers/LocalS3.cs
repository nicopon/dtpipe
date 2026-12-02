using System;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Helpers;

/// <summary>The S3-compatible server of tests/infra, seen by a client that is not dtpipe's.</summary>
internal static class LocalS3
{
    public const string Endpoint = "http://127.0.0.1:9000";
    public const string AccessKey = "minioadmin";
    public const string SecretKey = "minioadmin";
    public const string Bucket = "dtpipe-s3-integ";

    public static AmazonS3Client Client()
        => new(new BasicAWSCredentials(AccessKey, SecretKey), new AmazonS3Config
        {
            ServiceURL = Endpoint,
            ForcePathStyle = true,
            AuthenticationRegion = "us-east-1",
            RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED,
            ResponseChecksumValidation = ResponseChecksumValidation.WHEN_REQUIRED,
        });

    public static IServiceProvider Services() => new ServiceCollection().AddLogging().BuildServiceProvider();

    /// <summary>
    /// Skips unless the server is the one to use, and creates the bucket every test writes into, so no test
    /// depends on the infrastructure's init or on running after another test.
    /// </summary>
    public static async Task EnsureAsync()
    {
        if (!DockerHelper.ShouldReuseInfrastructure() || !await IsReachableAsync())
        {
            Assert.Skip("S3 integration tests require DTPIPE_TEST_REUSE_INFRA=true with an S3 server on 127.0.0.1:9000.");
        }

        using var client = Client();
        try
        {
            await client.PutBucketAsync(Bucket);
        }
        catch (AmazonS3Exception ex) when (ex.ErrorCode is "BucketAlreadyOwnedByYou" or "BucketAlreadyExists")
        {
        }
    }

    public static async Task<byte[]> DownloadAsync(AmazonS3Client client, string key)
    {
        using var response = await client.GetObjectAsync(Bucket, key);
        var copy = new MemoryStream();
        await response.ResponseStream.CopyToAsync(copy);
        return copy.ToArray();
    }

    /// <summary>
    /// The unfinished multipart uploads of one key. The server lists them for an exact key prefix only.
    /// </summary>
    public static async Task<int> PendingUploadsAsync(AmazonS3Client client, string key)
    {
        var response = await client.ListMultipartUploadsAsync(
            new ListMultipartUploadsRequest { BucketName = Bucket, Prefix = key });
        return response.MultipartUploads?.Count(u => u.Key == key) ?? 0;
    }

    public static Task DeleteAsync(AmazonS3Client client, string key, CancellationToken ct = default)
        => client.DeleteObjectAsync(Bucket, key, ct);

    private static async Task<bool> IsReachableAsync()
    {
        try
        {
            using var tcp = new TcpClient();
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
            await tcp.ConnectAsync("127.0.0.1", 9000, cts.Token);
            return true;
        }
        catch
        {
            return false;
        }
    }
}
