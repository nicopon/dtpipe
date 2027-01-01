using Apache.Arrow;
using Apache.Arrow.Types;
using DtPipe.Contracts;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Tests.Helpers;
using Xunit;

namespace DtPipe.Tests.Unit.Contracts;

/// <summary>Where <c>schema-load</c> finds the file it names.</summary>
[Collection(SessionStateCollection.Name)]
public sealed class DeclaredSchemaFileTests : IDisposable
{
    private readonly string _name = "test_schema_" + Guid.NewGuid().ToString("N");

    private string NamedPath => Path.Combine(".dtpipe", "schemas", _name + ".dtschema");

    public void Dispose()
    {
        if (File.Exists(NamedPath)) File.Delete(NamedPath);
    }

    /// <summary>A <c>.dtschema</c> a person already holds is read by its name, with or without its extension; nothing writes one.</summary>
    [Theory]
    [InlineData("")]
    [InlineData(".dtschema")]
    public void A_Dtschema_Is_Read_By_Its_Name(string extension)
    {
        var schema = new Schema([new Field("id", Int64Type.Default, false), new Field("tags", new ListType(StringType.Default), true)], null);
        Directory.CreateDirectory(Path.GetDirectoryName(NamedPath)!);
        File.WriteAllText(NamedPath,
            $$"""{ "version": 2, "builtAt": "2026-01-02T03:04:05Z", "readerType": "jsonl", "schema": {{ArrowSchemaSerializer.SerializePretty(schema)}} }""");

        var declared = DeclaredSchema.Load(_name + extension, mode: null);

        Assert.Equal(DataContract.ComputeHash(schema), DataContract.ComputeHash(declared.Schema));
    }

    [Fact]
    public void A_File_That_Does_Not_Exist_Is_Named()
    {
        var fault = Assert.Throws<FileNotFoundException>(() => DeclaredSchema.Load(_name, mode: null));

        Assert.Contains(_name, fault.Message);
        Assert.Contains("--contract-save", fault.Message);
    }
}
