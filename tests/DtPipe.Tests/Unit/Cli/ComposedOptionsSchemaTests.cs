using System;
using System.Collections.Generic;
using System.Linq;
using Apache.Arrow.Types;
using DtPipe.Adapters.Azure;
using DtPipe.Adapters.Csv;
using DtPipe.Adapters.JsonL;
using DtPipe.Cli.Infrastructure;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Core.Options;
using DtPipe.Engine;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace DtPipe.Tests.Unit.Cli;

/// <summary>
/// The schema path of a provider that binds the options of its file format: the format's options
/// are found through the factory as the CLI wraps it, from the run's connection route.
/// </summary>
public class ComposedOptionsSchemaTests
{
    private static (CliStreamReaderFactory Factory, OptionsRegistry Registry) AzureReader(string input)
    {
        var registry = new OptionsRegistry();
        registry.Register(new ConnectionRoute(input, "out.csv"));
        registry.Register(new AzureReaderOptions());
        registry.Register(new CsvReaderOptions());
        var sp = new ServiceCollection().BuildServiceProvider();
        return (new CliStreamReaderFactory(new AzureReaderDescriptor(), registry, sp), registry);
    }

    [Fact]
    public void InjectSchema_SetsTheColumnTypesOfTheFormatOfTheRoute()
    {
        var (factory, registry) = AzureReader("az://c/in.csv");
        var schema = new Apache.Arrow.Schema.Builder()
            .Field(f => f.Name("Id").DataType(Int32Type.Default))
            .Build();

        ExportService.InjectSchema(factory, registry, ArrowSchemaSerializer.SerializeCompact(schema));

        Assert.Equal("Id:int32", registry.Get<CsvReaderOptions>().ColumnTypes);
    }

    [Fact]
    public void FindReaderOption_FindsTheSchemaOptionsOfTheFormatOfTheRoute()
    {
        var (factory, registry) = AzureReader("az://c/in.csv");
        var csv = registry.Get<CsvReaderOptions>();
        csv.SchemaSave = "saved";
        csv.SchemaLoad = "loaded";

        var state = new ExportRunState(null!, new PipelineOptions(), "azure", "out.csv", [], factory,
            new NoWriterFactory(), registry, null, null, true, false);

        var found = state.FindReaderOption<ISchemaPersistenceAware>();

        Assert.Same(csv, found);
        Assert.Equal("saved", found!.SchemaSave);
        Assert.Equal("loaded", found.SchemaLoad);
    }

    [Fact]
    public void OptionTypesFor_FollowsTheExtensionOfTheConnection()
    {
        var (factory, _) = AzureReader("az://c/in.csv");

        Assert.Equal([typeof(AzureReaderOptions), typeof(CsvReaderOptions)], factory.OptionTypesFor("az://c/in.csv"));
        Assert.Equal([typeof(AzureReaderOptions), typeof(JsonLReaderOptions)], factory.OptionTypesFor("az://c/in.jsonl"));
        Assert.Equal([typeof(AzureReaderOptions)], factory.OptionTypesFor("az://c/in.unknown"));
        Assert.Equal([typeof(AzureReaderOptions)], factory.OptionTypesFor(null));
        Assert.Contains(typeof(CsvReaderOptions), factory.AllOptionTypes);
        Assert.Equal(typeof(AzureReaderOptions), factory.AllOptionTypes[0]);
    }

    [Fact]
    public void ANonComposedFactory_BindsItsOptionsTypeAlone()
    {
        var factory = new CliStreamReaderFactory(new CsvReaderDescriptor(), new OptionsRegistry(),
            new ServiceCollection().BuildServiceProvider());

        Assert.Equal([typeof(CsvReaderOptions)], factory.OptionTypesFor("in.csv"));
        Assert.Equal([typeof(CsvReaderOptions)], factory.AllOptionTypes);
    }

    [Fact]
    public void Azure_CreateWithoutTheRunRegistry_IsRefused()
    {
        var sp = new ServiceCollection().BuildServiceProvider();

        Assert.Throws<NotSupportedException>(
            () => new AzureReaderDescriptor().Create("az://c/in.csv", new AzureReaderOptions(), sp));
        Assert.Throws<NotSupportedException>(
            () => new AzureWriterDescriptor().Create("az://c/out.csv", new AzureWriterOptions(), sp));
    }

    private sealed class NoWriterFactory : IDataWriterFactory
    {
        public string ComponentName => "none";
        public string Category => "Test";
        public Type OptionsType => typeof(EmptyOptions);
        public bool CanHandle(string cs) => false;
        public IEnumerable<Type> GetSupportedOptionTypes() => [OptionsType];
        public IDataWriter Create(OptionsRegistry registry) => throw new NotSupportedException();
    }
}
