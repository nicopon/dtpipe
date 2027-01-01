using System.Diagnostics;
using AwesomeAssertions;
using DtPipe.Adapters.Xml;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Xml;

/// <summary>
/// A record read to find the types or the schema is a record of the run: none is lost, whether the source can be read again
/// or not.
/// </summary>
public class XmlSampleTests
{
    private const string Document = "<l><o><id>1</id></o><o><id>2</id></o><o><id>3</id></o><o><id>4</id></o><o><id>5</id></o></l>";

    // Console.OpenStandardInput() opens the stream of the process, whatever Console.SetIn gave: only a process of its own has
    // a standard input to read.
    [Theory]
    [InlineData("//o", "--max-sample", "2")]
    [InlineData("/l/o", "--max-sample", "2")]
    [InlineData("//o", "--auto-column-types")]
    [InlineData("/l/o", "--auto-column-types", "--max-sample", "2")]
    [InlineData("//o", "--column-types", "id:int32")]
    [InlineData("//o", "--column-types", "id:int32,late:string", "--drop", "late")]
    public async Task Standard_Input_Gives_Every_Record_Whatever_The_Sample(string path, params string[] options)
    {
        var start = new ProcessStartInfo("dotnet")
        {
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        string[] args = [Path.Combine(AppContext.BaseDirectory, "DtPipe.dll"), "-i", "xml:-", "--path", path, .. options, "-o", "csv:-", "--no-stats"];
        foreach (var arg in args)
            start.ArgumentList.Add(arg);

        using var process = Process.Start(start)!;
        await process.StandardInput.WriteAsync(Document);
        process.StandardInput.Close();
        var error = process.StandardError.ReadToEndAsync();
        var output = await process.StandardOutput.ReadToEndAsync();
        await process.WaitForExitAsync();

        process.ExitCode.Should().Be(0, await error);
        output.Split('\n', StringSplitOptions.RemoveEmptyEntries).Select(l => l.Trim()).Should().Equal("id", "1", "2", "3", "4", "5");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Types_Suggested_On_An_Open_Reader_Take_No_Record_From_It(bool autoColumnTypes)
    {
        var path = Path.Combine(Path.GetTempPath(), $"xml_sample_{Guid.NewGuid()}.xml");
        await File.WriteAllTextAsync(path, Document);
        try
        {
            await using var reader = new XmlStreamReader(path, new XmlReaderOptions { Path = "//o", AutoColumnTypes = autoColumnTypes });
            await reader.OpenAsync();

            (await reader.InferColumnTypesAsync(3)).Should().ContainKey("id").WhoseValue.Should().Be("int32");

            var ids = new List<string?>();
            await foreach (var rows in reader.ReadAsRowsAsync(10))
                ids.AddRange(rows.ToArray().Select(r => r[0]?.ToString()));
            ids.Should().Equal("1", "2", "3", "4", "5");
        }
        finally
        {
            File.Delete(path);
        }
    }
}
