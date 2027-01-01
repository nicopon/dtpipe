using DtPipe.Core.Pipelines.Dag;
using DtPipe.Tests.Unit.Core;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

public class JobDagDefinition_JsonTests
{
    [Fact]
    public void A_Golden_Dag_Reads_Back_From_Its_Json()
    {
        VerifyRoundTrip(GoldenDagDefinitions.Linear_SingleBranch);
        VerifyRoundTrip(GoldenDagDefinitions.Dag_TwoInputs_OneOutput);
        VerifyRoundTrip(GoldenDagDefinitions.Dag_SourcePlusSqlProcessor);
        VerifyRoundTrip(GoldenDagDefinitions.Dag_FanOut_OneSourceTwoConsumers);
        VerifyRoundTrip(GoldenDagDefinitions.Dag_SqlProcessor_WithRef);
    }

    private void VerifyRoundTrip(JobDagDefinition original)
    {
        var json = original.ToJson();
        var deserialized = JobDagDefinition.FromJson(json);

        Assert.NotNull(deserialized);
        Assert.Equal(original.Branches.Count, deserialized.Branches.Count);
        for (int i = 0; i < original.Branches.Count; i++)
        {
            Assert.Equal(original.Branches[i].Alias, deserialized.Branches[i].Alias);
            Assert.Equal(original.Branches[i].Input, deserialized.Branches[i].Input);
            Assert.Equal(original.Branches[i].Output, deserialized.Branches[i].Output);
            Assert.Equal(original.Branches[i].StreamingAliases, deserialized.Branches[i].StreamingAliases);
            Assert.Equal(original.Branches[i].ProcessorName, deserialized.Branches[i].ProcessorName);
            Assert.Equal(original.Branches[i].HasStreamTransformer, deserialized.Branches[i].HasStreamTransformer);
        }
    }
}
