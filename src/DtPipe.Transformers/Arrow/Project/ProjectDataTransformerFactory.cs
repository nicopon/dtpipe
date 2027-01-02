using DtPipe.Core.Abstractions;
using DtPipe.Core.Pipelines;
using DtPipe.Transformers.Abstract;

namespace DtPipe.Transformers.Arrow.Project;

public class ProjectDataTransformerFactory : TransformerFactoryBase<ProjectOptions>
{
    public override string ComponentName => "project";

    public override string Category => "Transformers";

    public override bool IsDeclarative => true;
    public override Type OptionsType => typeof(DtPipe.Transformers.Arrow.Project.ProjectOptions);

    protected override IDataTransformer? CreateFromTypedOptions(ProjectOptions options)
        => new ProjectDataTransformer(options) is { NamesAColumn: true } step ? step : null;

    public override object? CreateOptionsFromYaml(TransformerConfig config)
    {
        // A mapping names a column to keep; project, drop and rename are also plain options.
        var options = new ProjectOptions();
        if (config.Mappings is { Count: > 0 })
            options.Project = config.Mappings.Keys;

        return options;
    }
}
