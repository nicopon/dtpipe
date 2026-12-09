using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Apache.Arrow.Serialization.Dynamic;

namespace Apache.Arrow.Serialization.Accessors;

internal class DynamicStructTypeAccessor : ArrowSerializer.StructTypeAccessorBase
{
    private readonly List<string> _fieldNames;
    public override List<ArrowSerializer.TypeAccessor> ChildAccessors { get; }
    private readonly Dictionary<string, int> _fieldMapping;
    private readonly StructType _structType;

    public DynamicStructTypeAccessor(Schema schema)
    {
        _fieldNames = schema.FieldsList.Select(f => f.Name).ToList();
        _fieldMapping = _fieldNames.Select((name, index) => (name, index)).ToDictionary(x => x.name, x => x.index);
        ChildAccessors = schema.FieldsList.Select(ArrowSerializer.TypeAccessor.CreateFromField).ToList();
        _structType = new StructType(schema.FieldsList);
    }

    public DynamicStructTypeAccessor(StructType structType)
    {
        _fieldNames = structType.Fields.Select(f => f.Name).ToList();
        _fieldMapping = _fieldNames.Select((name, index) => (name, index)).ToDictionary(x => x.name, x => x.index);
        ChildAccessors = structType.Fields.Select(ArrowSerializer.TypeAccessor.CreateFromField).ToList();
        _structType = structType;
    }

    public override IArrowArrayBuilder CreateBuilder(MemoryAllocator? allocator, ArrowSerializer.CapacityInfo? capacity)
    {
        var builders = new List<IArrowArrayBuilder>();
        for (int i = 0; i < ChildAccessors.Count; i++)
        {
            var name = _fieldNames[i];
            ArrowSerializer.CapacityInfo? childCap = null;
            capacity?.Children.TryGetValue(name, out childCap);
            builders.Add(ChildAccessors[i].CreateBuilder(allocator, childCap));
        }
        return new ArrowSerializer.StructArrayManualBuilder(_structType, ChildAccessors, builders, this, capacity?.Count ?? 0);
    }

    public override List<IArrowArrayBuilder> CreateChildBuilders(MemoryAllocator? allocator, ArrowSerializer.CapacityInfo? capacity)
    {
        var builders = new List<IArrowArrayBuilder>();
        for (int i = 0; i < ChildAccessors.Count; i++)
        {
            ArrowSerializer.CapacityInfo? childCap = null;
            capacity?.Children.TryGetValue(_fieldNames[i], out childCap);
            builders.Add(ChildAccessors[i].CreateBuilder(allocator, childCap));
        }
        return builders;
    }

    public override void AppendChildren(object value, List<IArrowArrayBuilder> builders)
    {
        IDictionary? dict = value as IDictionary;
        if (dict == null)
        {
            if (value is System.Text.Json.Nodes.JsonObject jo) dict = new JsonObjectWrapper(jo);
            else if (value is IDictionary<string, object?> gd) dict = new DictionaryWrapper(gd);
        }

        if (dict == null)
        {
            // Struct promotion: if the schema expects a struct but we got a scalar,
            // and the struct contains a '_value' field (commonly used for XML mixed content),
            // promote the scalar to a dictionary with that key.
            if (_fieldMapping.ContainsKey("_value"))
            {
                var promotedDict = new Dictionary<string, object?>(1, StringComparer.Ordinal);
                promotedDict["_value"] = value;
                dict = promotedDict;
            }
            else
            {
                // Appending nothing would leave the struct's children shorter than the struct.
                throw new InvalidCastException($"A value of type {value.GetType().Name} is not a struct.");
            }
        }

        var processedIndices = new HashSet<int>();

        foreach (DictionaryEntry entry in dict)
        {
            var key = entry.Key.ToString()!;
            if (_fieldMapping.TryGetValue(key, out int index))
            {
                try
                {
                    ChildAccessors[index].Append(entry.Value, builders[index]);
                }
                catch (ArrowValueException fault)
                {
                    // A scalar child's appender names the child already; a struct or a list names what lies under it.
                    throw ChildAccessors[index] is ArrowSerializer.FieldTypeAccessor ? fault : fault.Under(key);
                }
                catch (Exception fault) when (ArrowValueException.IsValueFault(fault))
                {
                    throw new ArrowValueException(key, _structType.Fields[index].DataType, fault.GetType().Name);
                }
                processedIndices.Add(index);
            }
            else
            {
                // Gracefully skip unknown keys not present in the initial schema 
                // to prevent crashing on sparse/heterogeneous data.
                continue;
            }
        }

        for (int i = 0; i < ChildAccessors.Count; i++)
        {
            if (!processedIndices.Contains(i))
            {
                ArrowSerializer.AppendNull(builders[i]);
            }
        }
    }

    public override void Append(object? value, IArrowArrayBuilder builder)
    {
        ((ArrowSerializer.StructArrayManualBuilder)builder).AppendValue(value);
    }

    public override IArrowArray Build(IArrowArrayBuilder builder) => ((ArrowSerializer.StructArrayManualBuilder)builder).Build();

    public override void CollectCapacity(object? value, ArrowSerializer.CapacityInfo info)
    {
        if (value == null) return;
        info.Count++;
        IDictionary? dict = value as IDictionary;
        if (dict == null)
        {
            if (value is System.Text.Json.Nodes.JsonObject jo) dict = new JsonObjectWrapper(jo);
            else if (value is IDictionary<string, object?> gd) dict = new DictionaryWrapper(gd);
        }

        if (dict == null) return;
        foreach (DictionaryEntry entry in dict)
        {
            var key = entry.Key.ToString()!;
            if (_fieldMapping.TryGetValue(key, out int index))
            {
                var childInfo = ArrowSerializer.StructTypeAccessor.GetOrAddChildInfo(info, key);
                ChildAccessors[index].CollectCapacity(entry.Value, childInfo);
            }
        }
    }
}
