using System;
using Apache.Arrow;
using Apache.Arrow.Ado;
using Apache.Arrow.Types;
using Xunit;

namespace DtPipe.Tests.Unit.ApacheArrowAdo;

/// <summary>
/// <see cref="RecordBatchDataReader.GetChars"/> decodes a text once per cell it is asked about: a text read
/// in pieces is the same text whichever column and row the pieces alternate with.
/// </summary>
public class RecordBatchDataReaderCharsTests
{
    [Fact]
    public void Pieces_Of_Two_Columns_And_Two_Rows_Read_Back_Whole_When_Interleaved()
    {
        // cells[column][row]
        string[][] cells = [["alpha-alpha-alpha", "gamma"], ["beta", "delta-delta"]];
        using var batch = new RecordBatch(
            new Schema.Builder()
                .Field(new Field("a", StringType.Default, true))
                .Field(new Field("b", StringType.Default, true))
                .Build(),
            [Column(cells[0][0], cells[0][1]), Column(cells[1][0], cells[1][1])],
            2);
        using var reader = new RecordBatchDataReader(batch);

        for (var row = 0; row < 2; row++)
        {
            Assert.True(reader.Read());
            var chunk = new char[4];
            var read = new[] { "", "" };
            // One piece of each column in turn, so a text kept for the last column read would be the wrong one.
            for (var offset = 0L; read[0].Length < cells[0][row].Length || read[1].Length < cells[1][row].Length; offset += chunk.Length)
            {
                for (var column = 0; column < 2; column++)
                {
                    var n = reader.GetChars(column, offset, chunk, 0, chunk.Length);
                    read[column] += new string(chunk, 0, (int)n);
                }
            }

            Assert.Equal([cells[0][row], cells[1][row]], read);
        }
    }

    [Fact]
    public void A_Null_After_A_Text_Is_Not_Read_As_The_Text()
    {
        var text = new StringArray.Builder().Append("kept").AppendNull().Build();
        using var batch = new RecordBatch(new Schema.Builder().Field(new Field("t", StringType.Default, true)).Build(), [text], 2);
        using var reader = new RecordBatchDataReader(batch);

        Assert.True(reader.Read());
        Assert.Equal(4, reader.GetChars(0, 0, null, 0, 0));
        Assert.True(reader.Read());
        Assert.Throws<InvalidCastException>(() => reader.GetChars(0, 0, null, 0, 0));
    }

    private static StringArray Column(string row0, string row1) => new StringArray.Builder().Append(row0).Append(row1).Build();
}
