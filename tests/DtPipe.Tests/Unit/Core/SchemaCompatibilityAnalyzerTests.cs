using DtPipe.Cli.Infrastructure;
using DtPipe.Core.Infrastructure.Arrow;
using DtPipe.Core.Abstractions;
using DtPipe.Core.Models;
using DtPipe.Core.Validation;
using Xunit;

namespace DtPipe.Tests.Unit.Core;

public class SchemaCompatibilityAnalyzerTests
{
    [Fact]
    public void Analyze_WhenTargetDoesNotExist_ReturnsWillBeCreatedStatus()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), true)
        };

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, null);

        // Assert
        Assert.True(report.IsCompatible);
        Assert.Equal(2, report.Columns.Count);
        Assert.All(report.Columns, c => Assert.Equal(CompatibilityStatus.WillBeCreated, c.Status));
    }

    [Fact]
    public void Analyze_WhenTargetExistsButEmpty_ReturnsWillBeCreatedStatus()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), true)
        };

        var targetSchema = new TargetSchemaInfo([], false, null, null, null);

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, targetSchema);

        // Assert
        Assert.True(report.IsCompatible);
        Assert.All(report.Columns, c => Assert.Equal(CompatibilityStatus.WillBeCreated, c.Status));
    }

    [Fact]
    public void Analyze_WhenTypesMatch_ReturnsCompatibleStatus()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Name", typeof(string), true)
        };

        var targetSchema = new TargetSchemaInfo(
            new List<TargetColumnInfo>
            {
                new("Id", "INTEGER", ArrowTypeMapper.GetField("Id", typeof(int)), false, true, false),
                new("Name", "VARCHAR(100)", ArrowTypeMapper.GetField("Name", typeof(string)), true, false, false, 100)
            },
            Exists: true,
            RowCount: 0,
            SizeBytes: 1024,
            PrimaryKeyColumns: new[] { "Id" }
        );

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, targetSchema);

        // Assert
        Assert.True(report.IsCompatible);
        Assert.Equal(2, report.Columns.Count);
        Assert.All(report.Columns, c => Assert.Equal(CompatibilityStatus.Compatible, c.Status));
    }

    [Fact]
    public void Analyze_WhenColumnMissingInTarget_ReturnsError()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false),
            new("Email", typeof(string), true) // Not in target
        };

        var targetSchema = new TargetSchemaInfo(
            new List<TargetColumnInfo>
            {
                new("Id", "INTEGER", ArrowTypeMapper.GetField("Id", typeof(int)), false, true, false)
            },
            Exists: true,
            RowCount: 100,
            SizeBytes: 2048,
            PrimaryKeyColumns: new[] { "Id" }
        );

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, targetSchema);

        // Assert
        Assert.False(report.IsCompatible);
        Assert.Single(report.Errors);
        Assert.Contains("Email", report.Errors[0]);

        var emailCol = report.Columns.First(c => c.ColumnName == "Email");
        Assert.Equal(CompatibilityStatus.MissingInTarget, emailCol.Status);
    }

    [Fact]
    public void Analyze_WhenExtraColumnInTargetIsNullable_ReturnsWarning()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false)
        };

        var targetSchema = new TargetSchemaInfo(
            new List<TargetColumnInfo>
            {
                new("Id", "INTEGER", ArrowTypeMapper.GetField("Id", typeof(int)), false, true, false),
                new("LegacyField", "VARCHAR(50)", ArrowTypeMapper.GetField("LegacyField", typeof(string)), true, false, false) // Extra nullable
            },
            Exists: true,
            RowCount: 50,
            SizeBytes: 1024,
            PrimaryKeyColumns: new[] { "Id" }
        );

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, targetSchema);

        // Assert
        Assert.True(report.IsCompatible); // Warnings don't make it incompatible
        Assert.Single(report.Warnings, w => w.Contains("LegacyField"));

        var legacyCol = report.Columns.First(c => c.ColumnName == "LegacyField");
        Assert.Equal(CompatibilityStatus.ExtraInTarget, legacyCol.Status);
    }

    [Fact]
    public void Analyze_WhenExtraColumnInTargetIsNotNull_ReturnsError()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false)
        };

        var targetSchema = new TargetSchemaInfo(
            new List<TargetColumnInfo>
            {
                new("Id", "INTEGER", ArrowTypeMapper.GetField("Id", typeof(int)), false, true, false),
                new("RequiredField", "INTEGER", ArrowTypeMapper.GetField("RequiredField", typeof(int)), false, false, false) // Extra NOT NULL
            },
            Exists: true,
            RowCount: 0,
            SizeBytes: null,
            PrimaryKeyColumns: new[] { "Id" }
        );

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, targetSchema);

        // Assert
        Assert.False(report.IsCompatible);
        Assert.Single(report.Errors, e => e.Contains("RequiredField"));

        var reqCol = report.Columns.First(c => c.ColumnName == "RequiredField");
        Assert.Equal(CompatibilityStatus.ExtraInTargetNotNull, reqCol.Status);
    }

    [Fact]
    public void Analyze_WhenNullabilityConflict_ReturnsWarning()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("Status", typeof(string), true) // Nullable source
        };

        var targetSchema = new TargetSchemaInfo(
            new List<TargetColumnInfo>
            {
                new("Status", "VARCHAR(20)", ArrowTypeMapper.GetField("Status", typeof(string)), false, false, false) // NOT NULL target
            },
            Exists: true,
            RowCount: 0,
            SizeBytes: null,
            PrimaryKeyColumns: null
        );

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, targetSchema);

        // Assert
        Assert.True(report.IsCompatible); // Nullability conflict is a warning, not error

        var statusCol = report.Columns.First(c => c.ColumnName == "Status");
        Assert.Equal(CompatibilityStatus.NullabilityConflict, statusCol.Status);
    }

    [Fact]
    public void Analyze_WhenTargetHasExistingData_AddsWarning()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("Id", typeof(int), false)
        };

        var targetSchema = new TargetSchemaInfo(
            new List<TargetColumnInfo>
            {
                new("Id", "INTEGER", ArrowTypeMapper.GetField("Id", typeof(int)), false, true, false)
            },
            Exists: true,
            RowCount: 10000,
            SizeBytes: 1024 * 1024 * 5, // 5 MB
            PrimaryKeyColumns: new[] { "Id" }
        );

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, targetSchema);

        // Assert
        Assert.True(report.IsCompatible);
        // Check for either "10,000" or "10 000" depending on locale
        Assert.Contains(report.Warnings, w => w.Contains("10") && w.Contains("rows"));
    }



    [Theory]
    [InlineData(typeof(sbyte), typeof(int), true)]
    [InlineData(typeof(uint), typeof(long), true)]
    [InlineData(typeof(long), typeof(float), false)]
    [InlineData(typeof(long), typeof(double), false)]
    [InlineData(typeof(double), typeof(float), false)]
    [InlineData(typeof(double), typeof(decimal), false)]
    public void IsNumericUpcast_Follows_The_Appenders_Rule(Type source, Type target, bool expected)
        => Assert.Equal(expected, SchemaCompatibilityAnalyzer.IsNumericUpcast(source, target));

    [Fact]
    public void Analyze_NumericUpcast_IsCompatible()
    {
        // Arrange
        var sourceSchema = new List<PipeColumnInfo>
        {
            new("SmallValue", typeof(short), false) // short
        };

        var targetSchema = new TargetSchemaInfo(
            new List<TargetColumnInfo>
            {
                new("SmallValue", "BIGINT", ArrowTypeMapper.GetField("SmallValue", typeof(long)), false, false, false) // long - larger
            },
            Exists: true,
            RowCount: 0,
            SizeBytes: null,
            PrimaryKeyColumns: null
        );

        // Act
        var report = SchemaCompatibilityAnalyzer.Analyze(sourceSchema, targetSchema);

        // Assert
        Assert.True(report.IsCompatible);
        Assert.Equal(CompatibilityStatus.Compatible, report.Columns[0].Status);
    }

    /// <summary>A writer whose conversion gives the same answer for any pair of types.</summary>
    private sealed class Answering(ColumnConversion? answer) : ITargetConversion
    {
        public IBatchConversion Into(IReadOnlyList<PipeColumnInfo> columns, TargetSchemaInfo target) => throw new NotSupportedException();

        public ColumnConversion? Judge(PipeColumnInfo column, TargetColumnInfo target) => answer;
    }

    /// <summary>
    /// Types that differ are the writer's to judge: only a pair it has no conversion for is an error. A writer that does not
    /// say is judged by the types.
    /// </summary>
    [Theory]
    [InlineData(ColumnConversion.Whole, CompatibilityStatus.Compatible, true, 0)]
    [InlineData(ColumnConversion.ByValue, CompatibilityStatus.JudgedByValue, true, 1)]
    [InlineData(ColumnConversion.None, CompatibilityStatus.TypeMismatch, false, 0)]
    [InlineData(null, CompatibilityStatus.TypeMismatch, false, 0)]
    public void Types_That_Differ_Are_Judged_As_The_Writer_Converts_Them(ColumnConversion? answer, CompatibilityStatus expected, bool accepted, int byValue)
    {
        var target = new TargetSchemaInfo([new("Day", "TEXT", ArrowTypeMapper.GetField("Day", typeof(string)), true, false, false)], true, 0, null, null);

        var report = SchemaCompatibilityAnalyzer.Analyze([new("Day", typeof(DateOnly), true)], target, null, new Answering(answer));

        Assert.Equal(expected, report.Columns[0].Status);
        Assert.Equal(accepted, report.IsCompatible);
        Assert.Equal(byValue, report.ValueWarnings.Count);
    }

    /// <summary>A column whose type no row gave is no mismatch: its source was read when it held none.</summary>
    [Fact]
    public void A_Type_No_Row_Gave_Is_No_Mismatch()
    {
        var target = new TargetSchemaInfo([new("n", "BIGINT", ArrowTypeMapper.GetField("n", typeof(long)), true, false, false)], true, 0, null, null);
        var column = new PipeColumnInfo("n", typeof(byte[]), true);

        Assert.False(SchemaCompatibilityAnalyzer.Analyze([column], target).IsCompatible);
        Assert.True(SchemaCompatibilityAnalyzer.Analyze([column.Rewritten(PipeColumnInfo.UnseenType(column.Field))], target).IsCompatible);
    }

    /// <summary>A NOT NULL column the source lacks is an error unless the database fills it.</summary>
    [Theory]
    [InlineData(true, CompatibilityStatus.ExtraInTarget)]
    [InlineData(false, CompatibilityStatus.ExtraInTargetNotNull)]
    public void A_Column_The_Database_Fills_Is_No_Error(bool filled, CompatibilityStatus expected)
    {
        var target = new TargetSchemaInfo(
        [
            new("Id", "INTEGER", ArrowTypeMapper.GetField("Id", typeof(int)), false, true, false),
            new("Made", "TIMESTAMP", ArrowTypeMapper.GetField("Made", typeof(DateTime)), false, false, false) { IsFilledByDatabase = filled }
        ], true, 0, null, ["Id"]);

        var report = SchemaCompatibilityAnalyzer.Analyze([new("Id", typeof(int), false)], target);

        Assert.Equal(expected, report.Columns.Single(c => c.ColumnName == "Made").Status);
        Assert.Equal(filled, report.IsCompatible);
    }
}
