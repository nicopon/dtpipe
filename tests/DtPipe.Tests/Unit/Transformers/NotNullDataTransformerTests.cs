using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;
using DtPipe.Tests.Unit.Conformance;
using DtPipe.Transformers.Arrow.NotNull;
using Xunit;

namespace DtPipe.Tests.Unit.Transformers;

public sealed class NotNullDataTransformerTests
{
    private static readonly PipeColumnInfo[] Columns = [new("id", typeof(int), true), new("name", typeof(string), true)];

    [Fact]
    public async Task The_First_Null_Stops_The_Run_Naming_Its_Column_And_Its_Record_Across_Batches()
    {
        var step = new NotNullDataTransformer(new NotNullOptions { Columns = ["ID, name"] });
        var announced = await step.InitializeAsync(Columns);
        Assert.All(announced, c => Assert.False(c.IsNullable));

        using var full = TestBatchBuilder.FromRows(Columns, [1, "a"], [2, "b"]);
        using var held = await step.TransformBatchAsync(full);
        Assert.All(held!.Schema.FieldsList, f => Assert.False(f.IsNullable));

        using var holed = TestBatchBuilder.FromRows(Columns, [3, "c"], [4, null]);
        var fault = await Assert.ThrowsAsync<ColumnValueRefusedException>(async () => await step.TransformBatchAsync(holed));
        Assert.Contains("Record 4", fault.Message);
        Assert.Contains("'name'", fault.Message);
    }

    [Fact]
    public async Task A_Column_The_Input_Does_Not_Have_Is_Refused()
    {
        var step = new NotNullDataTransformer(new NotNullOptions { Columns = ["id", "emial"] });

        var fault = await Assert.ThrowsAsync<InvalidOperationException>(async () => await step.InitializeAsync(Columns));

        Assert.Contains("'emial'", fault.Message);
    }

    /// <summary>A null is seen whatever the type holds it in: a type that counts none of its own would promise a value it lacks.</summary>
    [Fact]
    public async Task A_Null_Of_Any_Type_Is_Refused()
    {
        var missed = new List<string>();
        var holed = 0;
        foreach (var typeCase in ArrowTypeCases.All.Where(c => ArrowTypeMap.HasValueReading(c.Field.DataType)))
        {
            using var batch = new RecordBatch(new Schema([typeCase.Field], null), [typeCase.Build()], typeCase.Build().Length);
            var read = ArrowTypeMap.CompileValueReader(batch.Column(0), typeCase.Field);
            if (!Enumerable.Range(0, batch.Length).Any(i => read(i) is null)) continue;

            holed++;
            var step = new NotNullDataTransformer(new NotNullOptions { Columns = [typeCase.Field.Name] });
            await step.InitializeAsync(ArrowSchemaFactory.ToPipeColumns(batch.Schema));
            try
            {
                (await step.TransformBatchAsync(batch))?.Dispose();
                missed.Add(typeCase.Name);
            }
            catch (ColumnValueRefusedException) { }
        }
        Assert.True(holed > 0 && missed.Count == 0, $"{holed} types hold a null; let through: {string.Join(", ", missed)}");
    }
}
