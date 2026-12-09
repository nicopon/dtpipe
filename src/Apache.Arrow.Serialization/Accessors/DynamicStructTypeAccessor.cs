using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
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

    public override IArrowArrayBuilder CreateBuilder(ArrowSerializer.CapacityInfo? capacity)
        => new ArrowSerializer.StructArrayManualBuilder(_structType, ChildAccessors, CreateChildBuilders(capacity), this, capacity?.Count ?? 0);

    public override List<IArrowArrayBuilder> CreateChildBuilders(ArrowSerializer.CapacityInfo? capacity)
    {
        var builders = new List<IArrowArrayBuilder>();
        for (int i = 0; i < ChildAccessors.Count; i++)
        {
            ArrowSerializer.CapacityInfo? childCap = null;
            capacity?.Children.TryGetValue(_fieldNames[i], out childCap);
            builders.Add(ChildAccessors[i].CreateBuilder(childCap));
        }
        return builders;
    }

    public override void AppendChildren(object value, List<IArrowArrayBuilder> builders)
    {
        // A dictionary keyed by an ordinal comparer is read by walking the schema: each column looks its cell
        // up, with no enumerator entry boxed per key and no set of the columns seen. Any other comparer could
        // match a key the schema spells otherwise, so it keeps the key walk below.
        if (value is Dictionary<string, object?> plain && IsOrdinal(plain.Comparer))
        {
            for (int i = 0; i < ChildAccessors.Count; i++)
            {
                if (plain.TryGetValue(_fieldNames[i], out var cell))
                    AppendChild(i, cell, builders[i]);
                else
                    ArrowSerializer.AppendNull(builders[i]);
            }
            return;
        }

        IDictionary? dict = value as IDictionary;
        if (dict == null)
        {
            if (value is System.Text.Json.Nodes.JsonObject jo) dict = new JsonObjectWrapper(jo);
            else if (value is IDictionary<string, object?> gd) dict = new DictionaryWrapper(gd);
        }

        // Appending nothing would leave the struct's children shorter than the struct.
        if (dict == null)
            throw new InvalidCastException($"A value of type {value.GetType().Name} is not a struct.");

        var processedIndices = new HashSet<int>();

        foreach (DictionaryEntry entry in dict)
        {
            var key = entry.Key.ToString()!;
            if (_fieldMapping.TryGetValue(key, out int index))
            {
                AppendChild(index, entry.Value, builders[index]);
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

    private static bool IsOrdinal(IEqualityComparer<string> comparer)
        => ReferenceEquals(comparer, EqualityComparer<string>.Default) || ReferenceEquals(comparer, StringComparer.Ordinal);

    private void AppendChild(int index, object? cell, IArrowArrayBuilder builder)
    {
        try
        {
            ChildAccessors[index].Append(cell, builder);
        }
        catch (ArrowValueException fault)
        {
            // A scalar child's appender names the child already; a struct or a list names what lies under it.
            throw ChildAccessors[index] is ArrowSerializer.FieldTypeAccessor ? fault : fault.Under(_fieldNames[index]);
        }
        catch (Exception fault) when (ArrowValueException.IsValueFault(fault))
        {
            throw new ArrowValueException(_fieldNames[index], _structType.Fields[index].DataType, fault.GetType().Name);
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
                ChildAccessors[index].CollectCapacity(entry.Value, info.Child(key));
            }
        }
    }
}
