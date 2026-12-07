using System.Buffers.Binary;
using AwesomeAssertions;
using DtPipe.Adapters.Delta;
using Xunit;

namespace DtPipe.Tests.Unit.Adapters.Delta;

/// <summary>
/// The pieces of a deletion vector: Z85 text, the CRC-32, the portable RoaringBitmap in each of its three block forms,
/// and the three places a descriptor can keep it, the files being those Spark wrote.
/// </summary>
public sealed class DeltaDeletionVectorTests
{
    /// <summary>The test vector of the Z85 specification.</summary>
    [Fact]
    public void Z85_Decodes_The_Specification_Vector()
        => DeltaDeletionVectors.DecodeZ85("HelloWorld", 8, "t").Should().Equal(0x86, 0x4F, 0xD2, 0x6F, 0xB5, 0x59, 0xF7, 0x5B);

    [Fact]
    public void Z85_Is_Cut_To_The_Declared_Size_And_Refuses_What_It_Is_Not()
    {
        DeltaDeletionVectors.DecodeZ85("HelloWorld", 6, "t").Should().HaveCount(6);
        ((Action)(() => DeltaDeletionVectors.DecodeZ85("Hello", 8, "t"))).Should().Throw<InvalidDataException>();
        ((Action)(() => DeltaDeletionVectors.DecodeZ85("Hell~", 4, "t"))).Should().Throw<InvalidDataException>();
    }

    /// <summary>The example of the protocol: a random prefix, then the UUID of the file.</summary>
    [Fact]
    public void A_Relative_Vector_Names_Its_File_By_Prefix_And_Uuid()
        => DeltaDeletionVectors.RelativeKey("ab^-aqEH.-t@S}K{vb[*k^").Should().Be("ab/deletion_vector_d2c639aa-8816-431a-aaf6-d3fe2512ff61.bin");

    [Fact]
    public void A_Relative_Vector_Of_The_Fixture_Names_The_File_Spark_Wrote()
    {
        DeltaDeletionVectors.RelativeKey("L&cI=ejJubVBZruEhw{S").Should().Be("deletion_vector_94e070b1-2c46-4d4b-b2bb-06547d17aaf6.bin");
        DeltaDeletionVectors.RelativeKey("Sh8Dy(NCrjHkvuj8UB:S").Should().Be("deletion_vector_a8a439f0-eb2a-44b8-8689-292f1af51313.bin");
    }

    [Fact]
    public void Crc32_Is_The_Checksum_Of_The_Standard_Test_Text()
        => DeltaDeletionVectors.Crc32("123456789"u8).Should().Be(0xCBF43926u);

    [Fact]
    public async Task A_Vector_File_Is_Read_Checked_And_Counted()
    {
        var store = DeltaFixtures.Store("deletion_vectors");
        var snapshot = await DeltaFixtures.ReplayAsync("deletion_vectors");
        var vector = snapshot.Files.Values.Single(f => f.DeletionVector is not null).DeletionVector!;

        var rows = await DeltaDeletionVectors.LoadAsync(store, vector, "data", TestContext.Current.CancellationToken);

        rows.Cardinality.Should().Be(3);
        Enumerable.Range(0, 8).Where(i => rows.Contains(i)).Should().Equal(1, 3, 4);
        rows.Contains(1L << 32).Should().BeFalse();
    }

    [Fact]
    public async Task A_Vector_Whose_Checksum_Or_Count_Fails_Is_Refused()
    {
        var snapshot = await DeltaFixtures.ReplayAsync("deletion_vectors");
        var vector = snapshot.Files.Values.Single(f => f.DeletionVector is not null).DeletionVector!;
        var store = DeltaFixtures.Store("deletion_vectors");

        var wrongCount = () => DeltaDeletionVectors.LoadAsync(store, Copy(vector, cardinality: 9), "data", TestContext.Current.CancellationToken);
        var wrongSize = () => DeltaDeletionVectors.LoadAsync(store, Copy(vector, size: vector.SizeInBytes + 1), "data", TestContext.Current.CancellationToken);

        (await wrongCount.Should().ThrowAsync<InvalidDataException>()).Which.Message.Should().Contain("holds 3 rows, where the log declares 9");
        (await wrongSize.Should().ThrowAsync<InvalidDataException>()).Which.Message.Should().Contain("declares");
    }

    [Fact]
    public async Task A_Vector_Kept_Inline_Or_By_Path_Reads_As_The_File_Holds_It()
    {
        var snapshot = await DeltaFixtures.ReplayAsync("deletion_vectors");
        var vector = snapshot.Files.Values.Single(f => f.DeletionVector is not null).DeletionVector!;
        var store = DeltaFixtures.Store("deletion_vectors");
        var file = DeltaFixtures.PathOf("deletion_vectors") + "/" + DeltaDeletionVectors.RelativeKey(vector.PathOrInlineDv);
        var all = File.ReadAllBytes(file);
        var bitmap = all[(1 + 4)..(1 + 4 + vector.SizeInBytes)];

        var inline = new DeltaDeletionVector { StorageType = "i", PathOrInlineDv = Z85Encode(bitmap), SizeInBytes = bitmap.Length, Cardinality = 3 };
        var byPath = new DeltaDeletionVector { StorageType = "p", PathOrInlineDv = file, Offset = 1, SizeInBytes = bitmap.Length, Cardinality = 3 };
        var outside = new DeltaDeletionVector { StorageType = "p", PathOrInlineDv = "/elsewhere/dv.bin", Offset = 1, SizeInBytes = 1, Cardinality = 1 };

        foreach (var descriptor in new[] { inline, byPath })
        {
            var rows = await DeltaDeletionVectors.LoadAsync(store, descriptor, "data", TestContext.Current.CancellationToken);
            Enumerable.Range(0, 8).Where(i => rows.Contains(i)).Should().Equal(1, 3, 4);
        }
        var refused = () => DeltaDeletionVectors.LoadAsync(store, outside, "data", TestContext.Current.CancellationToken);
        await refused.Should().ThrowAsync<NotSupportedException>();
    }

    /// <summary>One bucket of each block form, then a bucket of a higher key: array, bit set and runs.</summary>
    [Fact]
    public void A_Bitmap_Holds_Its_Rows_In_Each_Block_Form()
    {
        var bytes = new List<byte>();
        void I32(int v) { var b = new byte[4]; BinaryPrimitives.WriteInt32LittleEndian(b, v); bytes.AddRange(b); }
        void U16(int v) { var b = new byte[2]; BinaryPrimitives.WriteUInt16LittleEndian(b, (ushort)v); bytes.AddRange(b); }
        void U64(ulong v) { var b = new byte[8]; BinaryPrimitives.WriteUInt64LittleEndian(b, v); bytes.AddRange(b); }

        I32(DeltaDeletedRows.MagicNumber);
        U64(2);

        // Bucket 0: cookie with runs, three blocks: 0 is an array {1, 5}, 1 a bit set, 2 a run 100..109.
        I32(0);
        I32(12347 | (2 << 16));
        bytes.Add(0b100);
        U16(0); U16(1);
        U16(1); U16(4999);
        U16(2); U16(9);
        U16(1); U16(5);
        for (var w = 0; w < 1024; w++) U64(w < 79 ? ulong.MaxValue : 0);
        U16(1); U16(100); U16(9);
        // Bucket 1: no run cookie, one array block holding 7.
        I32(1);
        I32(12346); I32(1);
        U16(0); U16(0);
        I32(0);
        U16(7);

        var rows = DeltaDeletedRows.Parse(bytes.ToArray());

        rows.Cardinality.Should().Be(2 + 79 * 64 + 10 + 1 - 0 - 0 + 0);
        new[] { 1L, 5, 2L }.Select(rows.Contains).Should().Equal(true, true, false);
        rows.Contains(65536 + 0).Should().BeTrue();
        rows.Contains(65536 + 79 * 64 - 1).Should().BeTrue();
        rows.Contains(65536 + 79 * 64).Should().BeFalse();
        rows.Contains(2 * 65536 + 100).Should().BeTrue();
        rows.Contains(2 * 65536 + 109).Should().BeTrue();
        rows.Contains(2 * 65536 + 110).Should().BeFalse();
        rows.Contains((1L << 32) + 7).Should().BeTrue();
        rows.Contains((1L << 32) + 8).Should().BeFalse();
    }

    private static DeltaDeletionVector Copy(DeltaDeletionVector v, int? size = null, long? cardinality = null) => new()
    {
        StorageType = v.StorageType, PathOrInlineDv = v.PathOrInlineDv, Offset = v.Offset,
        SizeInBytes = size ?? v.SizeInBytes, Cardinality = cardinality ?? v.Cardinality,
    };

    private static string Z85Encode(byte[] bytes)
    {
        const string alphabet = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";
        var padded = new byte[(bytes.Length + 3) / 4 * 4];
        bytes.CopyTo(padded, 0);
        var text = new char[padded.Length / 4 * 5];
        for (var g = 0; g < padded.Length / 4; g++)
        {
            var value = BinaryPrimitives.ReadUInt32BigEndian(padded.AsSpan(g * 4));
            for (var i = 4; i >= 0; i--)
            {
                text[g * 5 + i] = alphabet[(int)(value % 85)];
                value /= 85;
            }
        }
        return new string(text);
    }
}
