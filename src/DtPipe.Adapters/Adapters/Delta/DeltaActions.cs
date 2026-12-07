using System.Text.Json;
using System.Text.Json.Serialization;

namespace DtPipe.Adapters.Delta;

/// <summary>
/// One action of a Delta log: one line of a commit, or one row of a checkpoint. Exactly one property is set on an
/// action a writer produced; an action of a kind this model does not name reads with none set and changes nothing.
/// The field names are the protocol's, spelled by <see cref="JsonPropertyNameAttribute"/>; a field the model does
/// not name is ignored on read, as the protocol requires of a client.
/// </summary>
internal sealed class DeltaAction
{
    [JsonPropertyName("protocol")] public DeltaProtocol? Protocol { get; init; }

    [JsonPropertyName("metaData")] public DeltaMetadata? Metadata { get; init; }

    [JsonPropertyName("add")] public DeltaAddFile? Add { get; init; }

    [JsonPropertyName("remove")] public DeltaRemoveFile? Remove { get; init; }

    [JsonPropertyName("txn")] public DeltaTransaction? Transaction { get; init; }

    [JsonPropertyName("domainMetadata")] public DeltaDomainMetadata? DomainMetadata { get; init; }

    [JsonPropertyName("commitInfo")] public DeltaCommitInfo? CommitInfo { get; init; }

    /// <summary>A change data file: read by a change data reader only, it never changes the table's state.</summary>
    [JsonPropertyName("cdc")] public DeltaCdcFile? Cdc { get; init; }

    /// <summary>
    /// The two actions of a V2 checkpoint, kept as read: no replay here reads one, so a checkpoint that holds
    /// either is refused, naming <c>v2Checkpoint</c>, rather than replayed without the files it moves elsewhere.
    /// </summary>
    [JsonPropertyName("sidecar")] public JsonElement? Sidecar { get; init; }

    [JsonPropertyName("checkpointMetadata")] public JsonElement? CheckpointMetadata { get; init; }
}

internal sealed class DeltaProtocol
{
    [JsonPropertyName("minReaderVersion")] public int MinReaderVersion { get; init; }

    [JsonPropertyName("minWriterVersion")] public int MinWriterVersion { get; init; }

    /// <summary>Present when <see cref="MinReaderVersion"/> is 3.</summary>
    [JsonPropertyName("readerFeatures")] public IReadOnlyList<string>? ReaderFeatures { get; init; }

    /// <summary>Present when <see cref="MinWriterVersion"/> is 7.</summary>
    [JsonPropertyName("writerFeatures")] public IReadOnlyList<string>? WriterFeatures { get; init; }
}

internal sealed class DeltaFormat
{
    [JsonPropertyName("provider")] public string Provider { get; init; } = "parquet";

    [JsonPropertyName("options")] public IReadOnlyDictionary<string, string?> Options { get; init; } = new Dictionary<string, string?>();
}

internal sealed class DeltaMetadata
{
    [JsonPropertyName("id")] public string Id { get; init; } = "";

    [JsonPropertyName("name")] public string? Name { get; init; }

    [JsonPropertyName("description")] public string? Description { get; init; }

    [JsonPropertyName("format")] public DeltaFormat Format { get; init; } = new();

    /// <summary>The table's schema, a Spark StructType in JSON: <see cref="DeltaSchema"/> reads and writes it.</summary>
    [JsonPropertyName("schemaString")] public string SchemaString { get; init; } = "";

    [JsonPropertyName("partitionColumns")] public IReadOnlyList<string> PartitionColumns { get; init; } = [];

    [JsonPropertyName("createdTime")] public long? CreatedTime { get; init; }

    [JsonPropertyName("configuration")] public IReadOnlyDictionary<string, string?> Configuration { get; init; } = new Dictionary<string, string?>();

    /// <summary>True when the table property <paramref name="key"/> is set to <c>true</c>, case ignored.</summary>
    public bool IsEnabled(string key)
        => Configuration.TryGetValue(key, out var value) && string.Equals(value, "true", StringComparison.OrdinalIgnoreCase);
}

/// <summary>
/// Which rows of a data file a logical file no longer holds. The log keys a logical file by its path and
/// <see cref="UniqueId"/>, so a <c>remove</c> takes a file out only when it carries the same descriptor as the
/// <c>add</c> that put it in.
/// </summary>
internal sealed class DeltaDeletionVector
{
    [JsonPropertyName("storageType")] public string StorageType { get; init; } = "";

    [JsonPropertyName("pathOrInlineDv")] public string PathOrInlineDv { get; init; } = "";

    [JsonPropertyName("offset")] public int? Offset { get; init; }

    [JsonPropertyName("sizeInBytes")] public int SizeInBytes { get; init; }

    [JsonPropertyName("cardinality")] public long Cardinality { get; init; }

    [JsonIgnore]
    public string UniqueId => Offset is { } offset
        ? $"{StorageType}{PathOrInlineDv}@{offset}"
        : $"{StorageType}{PathOrInlineDv}";
}

internal sealed class DeltaAddFile
{
    /// <summary>A URI: relative to the table's root or absolute, encoded (<see cref="DeltaFilePath"/> decodes it).</summary>
    [JsonPropertyName("path")] public string Path { get; init; } = "";

    /// <summary>Partition column to value, serialized as text; null is a null partition value.</summary>
    [JsonPropertyName("partitionValues")] public IReadOnlyDictionary<string, string?> PartitionValues { get; init; } = new Dictionary<string, string?>();

    [JsonPropertyName("size")] public long Size { get; init; }

    [JsonPropertyName("modificationTime")] public long ModificationTime { get; init; }

    [JsonPropertyName("dataChange")] public bool DataChange { get; init; }

    /// <summary>The file's statistics, themselves JSON in a string.</summary>
    [JsonPropertyName("stats")] public string? Stats { get; init; }

    [JsonPropertyName("tags")] public IReadOnlyDictionary<string, string?>? Tags { get; init; }

    [JsonPropertyName("deletionVector")] public DeltaDeletionVector? DeletionVector { get; init; }

    [JsonPropertyName("baseRowId")] public long? BaseRowId { get; init; }

    [JsonPropertyName("defaultRowCommitVersion")] public long? DefaultRowCommitVersion { get; init; }

    [JsonPropertyName("clusteringProvider")] public string? ClusteringProvider { get; init; }
}

internal sealed class DeltaRemoveFile
{
    [JsonPropertyName("path")] public string Path { get; init; } = "";

    [JsonPropertyName("deletionTimestamp")] public long? DeletionTimestamp { get; init; }

    [JsonPropertyName("dataChange")] public bool DataChange { get; init; }

    [JsonPropertyName("extendedFileMetadata")] public bool? ExtendedFileMetadata { get; init; }

    [JsonPropertyName("partitionValues")] public IReadOnlyDictionary<string, string?>? PartitionValues { get; init; }

    [JsonPropertyName("size")] public long? Size { get; init; }

    [JsonPropertyName("stats")] public string? Stats { get; init; }

    [JsonPropertyName("tags")] public IReadOnlyDictionary<string, string?>? Tags { get; init; }

    [JsonPropertyName("deletionVector")] public DeltaDeletionVector? DeletionVector { get; init; }

    [JsonPropertyName("baseRowId")] public long? BaseRowId { get; init; }

    [JsonPropertyName("defaultRowCommitVersion")] public long? DefaultRowCommitVersion { get; init; }
}

/// <summary>An application's progress, recorded with the commit that made it: the latest per <see cref="AppId"/> wins.</summary>
internal sealed class DeltaTransaction
{
    [JsonPropertyName("appId")] public string AppId { get; init; } = "";

    [JsonPropertyName("version")] public long Version { get; init; }

    [JsonPropertyName("lastUpdated")] public long? LastUpdated { get; init; }
}

/// <summary>A named configuration kept by the table, which a writer preserves without reading it.</summary>
internal sealed class DeltaDomainMetadata
{
    [JsonPropertyName("domain")] public string Domain { get; init; } = "";

    [JsonPropertyName("configuration")] public string Configuration { get; init; } = "";

    [JsonPropertyName("removed")] public bool Removed { get; init; }
}

/// <summary>
/// What a commit says about itself. The protocol lets a writer store any JSON here, so every field this model
/// does not name is kept in <see cref="Other"/> and written back.
/// </summary>
internal sealed class DeltaCommitInfo
{
    [JsonPropertyName("timestamp")] public long? Timestamp { get; init; }

    [JsonPropertyName("inCommitTimestamp")] public long? InCommitTimestamp { get; init; }

    [JsonPropertyName("operation")] public string? Operation { get; init; }

    [JsonPropertyName("operationParameters")] public IReadOnlyDictionary<string, JsonElement>? OperationParameters { get; init; }

    [JsonPropertyName("isBlindAppend")] public bool? IsBlindAppend { get; init; }

    [JsonPropertyName("engineInfo")] public string? EngineInfo { get; init; }

    [JsonExtensionData] public Dictionary<string, JsonElement>? Other { get; init; }
}

internal sealed class DeltaCdcFile
{
    [JsonPropertyName("path")] public string Path { get; init; } = "";

    [JsonPropertyName("partitionValues")] public IReadOnlyDictionary<string, string?> PartitionValues { get; init; } = new Dictionary<string, string?>();

    [JsonPropertyName("size")] public long Size { get; init; }

    [JsonPropertyName("dataChange")] public bool DataChange { get; init; }

    [JsonPropertyName("tags")] public IReadOnlyDictionary<string, string?>? Tags { get; init; }
}
