using System.Text.Json;
using AwesomeAssertions;
using DtPipe.Adapters.Delta;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// The feature table judges a table before anything touches it: a feature in force that dtpipe does not honor refuses
/// the access, naming the feature, and a feature listed but not in force refuses nothing.
/// </summary>
public sealed class DeltaFeatureTableTests
{
    [Theory]
    [InlineData("simple", "Read", "")]
    [InlineData("simple", "Overwrite", "")]
    [InlineData("checkpointed", "Append", "")]
    [InlineData("partitioned", "Append", "")]
    [InlineData("multipart_checkpoint", "Overwrite", "")]
    [InlineData("timestamp_ntz", "Read", "")]
    [InlineData("timestamp_ntz", "Overwrite", "")]
    [InlineData("deletion_vectors", "Read", "")]
    [InlineData("deletion_vectors", "Overwrite", "")]
    [InlineData("deletion_vectors", "Rewrite", "")]
    [InlineData("change_data_feed", "Append", "")]
    [InlineData("change_data_feed", "Overwrite", "")]
    [InlineData("change_data_feed", "Rewrite", "changeDataFeed")]
    [InlineData("append_only", "Read", "")]
    [InlineData("append_only", "Append", "")]
    [InlineData("append_only", "Overwrite", "appendOnly")]
    [InlineData("append_only", "Rewrite", "appendOnly")]
    [InlineData("column_mapping", "Read", "")]
    [InlineData("column_mapping", "Append", "columnMapping")]
    [InlineData("check_constraint", "Read", "")]
    [InlineData("check_constraint", "Append", "checkConstraints")]
    [InlineData("generated_column", "Read", "")]
    [InlineData("generated_column", "Append", "generatedColumns")]
    public async Task An_Engine_Written_Table_Is_Judged_By_The_Features_In_Force(string table, string access, string refused)
    {
        var snapshot = await DeltaFixtures.ReplayAsync(table);

        Refused(snapshot.State, access).Should().Equal(Names(refused));
    }

    [Theory]
    // Writer-only features never refuse a read; a reader feature refuses every access.
    [InlineData(3, 7, "", "rowTracking,domainMetadata", "", "", "Read", "")]
    [InlineData(3, 7, "", "rowTracking,domainMetadata", "", "", "Append", "rowTracking")]
    [InlineData(3, 7, "", "rowTracking,domainMetadata", "delta.rowTrackingSuspended", "", "Append", "")]
    [InlineData(1, 7, "", "inCommitTimestamp", "delta.enableInCommitTimestamps", "", "Append", "inCommitTimestamp")]
    [InlineData(1, 7, "", "inCommitTimestamp", "", "", "Append", "")]
    [InlineData(3, 7, "typeWidening", "typeWidening", "", "", "Read", "typeWidening")]
    [InlineData(3, 7, "v2Checkpoint", "v2Checkpoint", "", "", "Read", "")]
    [InlineData(3, 7, "v2Checkpoint", "v2Checkpoint", "", "", "Append", "v2Checkpoint")]
    [InlineData(3, 7, "catalogManaged", "catalogManaged", "", "", "Read", "catalogManaged")]
    [InlineData(1, 7, "", "clustering,domainMetadata", "", "", "Read", "")]
    [InlineData(1, 7, "", "clustering,domainMetadata", "", "", "Append", "clustering")]
    [InlineData(1, 6, "", "", "", "delta.identity.start", "Append", "identityColumns")]
    [InlineData(1, 6, "", "", "", "", "Append", "")]
    [InlineData(1, 2, "", "", "", "delta.invariants", "Append", "invariants")]
    [InlineData(1, 2, "", "", "", "delta.invariants", "Read", "")]
    [InlineData(1, 7, "", "allowColumnDefaults", "", "CURRENT_DEFAULT", "Append", "allowColumnDefaults")]
    [InlineData(1, 7, "", "icebergCompatV2", "delta.enableIcebergCompatV2", "", "Append", "icebergCompatV2")]
    [InlineData(3, 7, "variantType", "variantType", "", "", "Read", "variantType")]
    [InlineData(3, 7, "variantShredding", "variantShredding", "", "", "Read", "variantShredding")]
    [InlineData(3, 7, "deletionVectors,timestampNtz,vacuumProtocolCheck", "deletionVectors,timestampNtz,vacuumProtocolCheck,domainMetadata,changeDataFeed",
        "delta.enableChangeDataFeed", "", "Overwrite", "")]
    // Spark lists these on tables that activate none of them.
    [InlineData(1, 7, "", "appendOnly,invariants,checkConstraints,generatedColumns,identityColumns,allowColumnDefaults,icebergCompatV1", "", "", "Overwrite", "")]
    [InlineData(3, 7, "futureFeature", "futureFeature", "", "", "Read", "futureFeature")]
    [InlineData(1, 7, "", "futureFeature", "", "", "Read", "")]
    [InlineData(1, 7, "", "futureFeature", "", "", "Append", "futureFeature")]
    public void A_Feature_Refuses_Only_The_Access_It_Binds_While_In_Force(
        int reader, int writer, string readerFeatures, string writerFeatures, string enabled, string columnMetadata, string access, string refused)
    {
        var state = State(reader, writer, readerFeatures, writerFeatures, enabled, columnMetadata);

        Refused(state, access).Should().Equal(Names(refused));
    }

    [Theory]
    [InlineData(4, 2, "Read", "minReaderVersion 4")]
    [InlineData(0, 2, "Read", "minReaderVersion 0")]
    [InlineData(1, 8, "Read", "")]
    [InlineData(1, 8, "Append", "minWriterVersion 8")]
    public void A_Protocol_Version_Beyond_The_Protocol_Is_Refused(int reader, int writer, string access, string refused)
        => Refused(State(reader, writer), access).Should().Equal(Names(refused));

    [Fact]
    public void A_Legacy_Writer_Version_Implies_Its_Features()
    {
        var withConstraint = State(1, 3, "", "", "", "") with
        {
            Metadata = new DeltaMetadata { SchemaString = "{}", Configuration = new Dictionary<string, string?> { ["delta.constraints.positive"] = "id > 0" } }
        };

        Refused(withConstraint, "Append").Should().Equal("checkConstraints");
        Refused(withConstraint with { Protocol = Protocol(1, 2) }, "Append").Should().BeEmpty();
    }

    [Fact]
    public void A_Refusal_Names_The_Table_The_Access_And_What_The_Feature_Asks()
    {
        var state = State(3, 7, "typeWidening,catalogManaged", "typeWidening,catalogManaged", "", "");

        var refuse = () => DeltaFeatures.EnsureSupported(state, DeltaAccess.Read, "/data/sales");

        var refusal = refuse.Should().Throw<DeltaFeatureRefusedException>();
        refusal.Which.Features.Should().Equal("catalogManaged", "typeWidening");
        refusal.WithMessage("dtpipe cannot read the Delta table at '/data/sales': 'catalogManaged' (it is supported: a reader must ask the managing catalog*'typeWidening'*");
    }

    [Fact]
    public void The_Table_Names_Each_Feature_Once_With_What_It_Asks_Of_Both_Sides()
    {
        DeltaFeatures.All.Select(f => f.Name).Should().OnlyHaveUniqueItems();
        DeltaFeatures.All.Should().AllSatisfy(f =>
        {
            f.Reader.Should().NotBeNullOrWhiteSpace();
            f.Writer.Should().NotBeNullOrWhiteSpace();
        });
    }

    [Theory]
    [InlineData("rowTracking")]
    [InlineData("inCommitTimestamp")]
    [InlineData("typeWidening")]
    [InlineData("catalogManaged")]
    public void A_Feature_Not_Implemented_Is_Refused(string name)
        => DeltaFeatures.Find(name)!.Decision.Should().Be(DeltaFeatureDecision.Refused);

    [Theory]
    [InlineData("deletionVectors")]
    [InlineData("timestampNtz")]
    [InlineData("domainMetadata")]
    [InlineData("vacuumProtocolCheck")]
    public void A_Feature_Implemented_Is_Honored(string name)
        => DeltaFeatures.Find(name)!.Decision.Should().Be(DeltaFeatureDecision.Honored);

    /// <summary>A reader honors these; a writer would have to do what dtpipe's writer does not.</summary>
    [Theory]
    [InlineData("columnMapping")]
    [InlineData("v2Checkpoint")]
    public void A_Feature_Honored_To_Read_Is_Refused_To_Write(string name)
        => DeltaFeatures.Find(name)!.Decision.Should().Be(DeltaFeatureDecision.ReadOnly);

    [Theory]
    [InlineData("name", "")]
    [InlineData("id", "columnMapping")]
    public void Column_Mapping_By_Id_Is_Refused_To_Read(string mode, string refused)
    {
        var state = State(2, 5, "", "", "", "") with
        {
            Metadata = new DeltaMetadata
            {
                SchemaString = "{}",
                Configuration = new Dictionary<string, string?> { ["delta.columnMapping.mode"] = mode },
            },
            Schema = new DeltaStructType([new DeltaStructField("a", new DeltaPrimitiveType("integer"), true,
                new Dictionary<string, System.Text.Json.JsonElement> { [DeltaSchema.PhysicalNameKey] = System.Text.Json.JsonDocument.Parse("\"col-1\"").RootElement.Clone() })]),
        };

        Refused(state, "Read").Should().Equal(Names(refused));
    }

    /// <summary>A change data feed asks for change data files of an access that changes rows, which dtpipe does not write.</summary>
    [Fact]
    public void A_Change_Data_Feed_Is_Honored_By_Whole_Files_And_Refuses_A_Rewrite()
        => DeltaFeatures.Find("changeDataFeed")!.Decision.Should().Be(DeltaFeatureDecision.RefusesRewrite);

    private static string[] Refused(DeltaTableState state, string access)
        => DeltaFeatures.Refusals(state, Enum.Parse<DeltaAccess>(access)).Select(r => r.Feature).ToArray();

    private static string[] Names(string list) => list.Split(',', StringSplitOptions.RemoveEmptyEntries);

    private static DeltaProtocol Protocol(int reader, int writer, string readerFeatures = "", string writerFeatures = "") => new()
    {
        MinReaderVersion = reader,
        MinWriterVersion = writer,
        ReaderFeatures = reader == DeltaFeatures.MaxReaderVersion ? Names(readerFeatures) : null,
        WriterFeatures = writer == DeltaFeatures.MaxWriterVersion ? Names(writerFeatures) : null,
    };

    /// <summary>A table of one column, <c>id</c>, which carries <paramref name="columnMetadata"/>.</summary>
    private static DeltaTableState State(
        int reader, int writer, string readerFeatures = "", string writerFeatures = "", string enabled = "", string columnMetadata = "")
    {
        var configuration = Names(enabled).ToDictionary(k => k, _ => (string?)"true");
        var metadata = Names(columnMetadata).ToDictionary(k => k, _ => JsonDocument.Parse("\"1\"").RootElement.Clone());
        return new DeltaTableState(
            Protocol(reader, writer, readerFeatures, writerFeatures),
            new DeltaMetadata { SchemaString = "{}", Configuration = configuration },
            new DeltaStructType([new DeltaStructField("id", new DeltaPrimitiveType("integer"), true, metadata)]));
    }
}
