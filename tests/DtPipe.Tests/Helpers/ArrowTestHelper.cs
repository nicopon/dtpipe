using Apache.Arrow;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Models;

namespace DtPipe.Tests.Helpers;

public static class ArrowTestHelper
{
    public static RecordBatch ToRecordBatch(this IEnumerable<object?[]> rows, IReadOnlyList<PipeColumnInfo> columns)
    {
        var schema = ArrowSchemaFactory.Create(columns);
        var rowList = rows.ToList();
        var nRows = rowList.Count;

        var appenders = schema.FieldsList.Select(ArrowTypeMapper.CreateAppender).ToArray();

        for (int r = 0; r < nRows; r++)
        {
            var row = rowList[r];
            for (int c = 0; c < columns.Count; c++)
            {
                var val = row[c];
                appenders[c].Append(val);
            }
        }

        var arrays = appenders.Select(a => a.Build()).ToList();
        return new RecordBatch(schema, arrays, nRows);
    }
}
