using Apache.Arrow;
using Apache.Arrow.Memory;
using Apache.Arrow.Types;
using Apache.Arrow.Arrays;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Serialization.Reflection;
using System.Collections;
using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;
using Apache.Arrow.Serialization.Dynamic;
using Apache.Arrow.Serialization.Accessors;

namespace Apache.Arrow.Serialization;

public static class ArrowSerializer
{
    private static readonly ConcurrentDictionary<Type, object> _cache = new();

    /// <summary>
    /// The items as one batch. An object's type gives the schema: a field per public property, in the order of
    /// their names, of the type <see cref="ArrowTypeMap.GetLogicalType(Type)"/> names for it. A dictionary or a
    /// JSON object takes its schema from the first item.
    /// </summary>
    public static async Task<RecordBatch> SerializeAsync<T>(IEnumerable<T> data, MemoryAllocator? allocator = null)
    {
        if (typeof(T) == typeof(object))
        {
            var s = new TypedSerializer<T>();
            return await Task.Run(() => s.Serialize(data, allocator));
        }

        var serializer = (TypedSerializer<T>)_cache.GetOrAdd(typeof(T), _ => new TypedSerializer<T>());
        return await Task.Run(() => serializer.Serialize(data, allocator));
    }

    /// <summary>
    /// The items as one batch of <paramref name="schema"/>, each column written at its field's type through
    /// <see cref="ArrowTypeMap.CompileAppender"/>: a value of the field's type or one that widens to it without
    /// loss enters, any other is refused with an <see cref="ArrowValueException"/> naming the field. An object's
    /// properties bind to the fields by name, a nested object's to its struct's fields: a field with no property,
    /// or a property with no field, is refused naming it.
    /// </summary>
    /// <exception cref="InvalidOperationException">The schema and the type do not name the same members.</exception>
    public static async Task<RecordBatch> SerializeAsync<T>(IEnumerable<T> data, Schema schema, MemoryAllocator? allocator = null)
    {
        var s = new TypedSerializer<T>(schema);
        return await Task.Run(() => s.Serialize(data, allocator));
    }

    internal class CapacityInfo
    {
        public int Count { get; set; } = 0;
        public Dictionary<string, CapacityInfo> Children { get; } = new();
    }

    private class TypedSerializer<T>
    {
        private Schema? _schema;
        private TypeAccessor? _rootAccessor;
        private readonly bool _isDynamic;

        public TypedSerializer()
        {
            _isDynamic = typeof(T) == typeof(object) ||
                         typeof(T).Name == "JsonObject" ||
                         typeof(IDictionary).IsAssignableFrom(typeof(T));
            if (!_isDynamic)
            {
                _schema = ArrowReflectionEngine.GetSchema(typeof(T));
                _rootAccessor = new StructTypeAccessor(typeof(T), _schema.FieldsList, path: null);
            }
        }

        public TypedSerializer(Schema schema)
        {
            _isDynamic = typeof(T) == typeof(object) ||
                         typeof(T).Name == "JsonObject" ||
                         typeof(IDictionary).IsAssignableFrom(typeof(T));
            _schema = schema;
            _rootAccessor = _isDynamic
                ? (TypeAccessor)new DynamicStructTypeAccessor(schema)
                : new StructTypeAccessor(typeof(T), schema.FieldsList, path: null);
        }

        public RecordBatch Serialize(IEnumerable<T> data, MemoryAllocator? allocator = null)
        {
            var list = data is ICollection<T> coll ? coll : data.ToList();
            int totalCount = list.Count;

            if (_isDynamic && _schema == null)
            {
                var first = list.FirstOrDefault(x => x != null);
                if (first == null) throw new InvalidOperationException("Cannot infer schema from empty/null dynamic collection.");

                IDictionary? dict = first as IDictionary;
                if (dict == null)
                {
                    if (first is System.Text.Json.Nodes.JsonObject jo) dict = new JsonObjectWrapper(jo);
                    else if (first is IDictionary<string, object?> gd) dict = new DictionaryWrapper(gd);
                }

                if (dict == null) throw new NotSupportedException($"Dynamic type {first.GetType().Name} is not supported. Use ExpandoObject or JsonObject.");

                _schema = new Schema(ArrowReflectionEngine.GetSchema(dict).FieldsList, null);
                _rootAccessor = new DynamicStructTypeAccessor(_schema);
            }

            var rootAccessor = (StructTypeAccessorBase)_rootAccessor!;

            // Step 1: Sampling for Capacity Estimation
            int sampleSize = Math.Min(100, totalCount);
            var sample = list.Take(sampleSize);
            var sampleEstimates = new CapacityInfo { Count = sampleSize };
            foreach (var item in sample)
            {
                _rootAccessor!.CollectCapacity(item, sampleEstimates);
            }

            // Step 2: Extrapolate estimates to global count
            var globalEstimates = Extrapolate(sampleEstimates, sampleSize, totalCount);

            // Step 3: Create pre-dimensionioned builders
            var topLevelBuilders = rootAccessor.CreateChildBuilders(allocator, globalEstimates);

            long record = 0;
            foreach (var item in list)
            {
                record++;
                try
                {
                    rootAccessor.AppendChildren(item!, topLevelBuilders);
                }
                catch (ArrowValueException fault)
                {
                    throw fault.AtRecord(record);
                }
            }

            var arrays = new List<IArrowArray>();
            for (int i = 0; i < topLevelBuilders.Count; i++)
            {
                arrays.Add(rootAccessor.ChildAccessors[i].Build(topLevelBuilders[i]));
            }

            return new RecordBatch(_schema!, arrays, totalCount);
        }

        private CapacityInfo Extrapolate(CapacityInfo sample, int sampleSize, int totalCount)
        {
            var global = new CapacityInfo { Count = totalCount };
            if (sampleSize == 0) return global;

            double scale = (double)totalCount / sampleSize;

            foreach (var kvp in sample.Children)
            {
                var childGlobal = new CapacityInfo
                {
                    Count = (int)Math.Ceiling(kvp.Value.Count * scale)
                };
                global.Children[kvp.Key] = childGlobal;
                // Recursively extrapolate deeper nested counts
                foreach (var nested in kvp.Value.Children)
                    childGlobal.Children[nested.Key] = ExtrapolateNested(nested.Value, kvp.Value.Count, childGlobal.Count);
            }
            return global;
        }

        private CapacityInfo ExtrapolateNested(CapacityInfo sample, int sampleParentCount, int globalParentCount)
        {
            var global = new CapacityInfo
            {
                Count = globalParentCount > 0 && sampleParentCount > 0
                ? (int)Math.Ceiling(sample.Count * ((double)globalParentCount / sampleParentCount))
                : 0
            };
            foreach (var kvp in sample.Children)
                global.Children[kvp.Key] = ExtrapolateNested(kvp.Value, sample.Count, global.Count);
            return global;
        }
    }

    internal static void AppendNull(IArrowArrayBuilder builder)
    {
        if (builder == null) return;
        switch (builder)
        {
            case ArrowAppender a: a.AppendNull(); break;
            case BooleanArray.Builder b: b.AppendNull(); break;
            case Int8Array.Builder b: b.AppendNull(); break;
            case Int16Array.Builder b: b.AppendNull(); break;
            case Int32Array.Builder b: b.AppendNull(); break;
            case Int64Array.Builder b: b.AppendNull(); break;
            case UInt8Array.Builder b: b.AppendNull(); break;
            case UInt16Array.Builder b: b.AppendNull(); break;
            case UInt32Array.Builder b: b.AppendNull(); break;
            case UInt64Array.Builder b: b.AppendNull(); break;
            case FloatArray.Builder b: b.AppendNull(); break;
            case DoubleArray.Builder b: b.AppendNull(); break;
            case StringArray.Builder b: b.AppendNull(); break;
            case BinaryArray.Builder b: b.AppendNull(); break;
            case Decimal128Array.Builder b: b.AppendNull(); break;
            case Decimal256Array.Builder b: b.AppendNull(); break;
            case FixedSizeBinaryArrayBuilder b: b.AppendNull(); break;
            case TimestampArray.Builder b: b.AppendNull(); break;
            case DurationArray.Builder b: b.AppendNull(); break;
            case Date32Array.Builder b: b.AppendNull(); break;
            case Date64Array.Builder b: b.AppendNull(); break;
            case Time32Array.Builder b: b.AppendNull(); break;
            case Time64Array.Builder b: b.AppendNull(); break;
            case ListArrayManualBuilder b: b.AppendNull(); break;
            case MapArrayManualBuilder b: b.AppendNull(); break;
            case StructArrayManualBuilder b: b.AppendNull(); break;
            default: builder.GetType().GetMethod("AppendNull")?.Invoke(builder, null); break;
        }
    }

    internal abstract class TypeAccessor
    {
        public abstract IArrowArrayBuilder CreateBuilder(MemoryAllocator? allocator, CapacityInfo? capacity);
        public abstract void Append(object? value, IArrowArrayBuilder builder);
        public abstract IArrowArray Build(IArrowArrayBuilder builder);
        public virtual void CollectCapacity(object? value, CapacityInfo info) { }

        /// <summary>
        /// The accessor of a member of CLR type <paramref name="type"/> written into <paramref name="field"/>. The
        /// field decides the column; the CLR type only how a member's value is reached. A scalar is written through
        /// <see cref="ArrowTypeMap.CompileAppender"/>, a struct binds its fields to the type's properties by name, a
        /// list its element field to the element type, a map its key and value fields to the dictionary's. A member
        /// of no CLR type of its own (<see cref="object"/>) is written as dynamic mode writes it.
        /// </summary>
        /// <param name="path">Where the field lies under the batch's columns, to name a refusal; null at the top.</param>
        public static TypeAccessor For(Type type, Field field, string? path)
        {
            var member = Nullable.GetUnderlyingType(type) ?? type;
            if (member == typeof(object)) return CreateFromField(field);
            return field.DataType switch
            {
                MapType mt => new MapTypeAccessor(member, mt, Named(path, field.Name)),
                StructType st => new StructTypeAccessor(member, st.Fields, Named(path, field.Name), st),
                ListType lt => new ListTypeAccessor(member, lt, Named(path, field.Name)),
                _ when member.IsEnum => new EnumTypeAccessor(field, member),
                _ => new FieldTypeAccessor(field),
            };
        }

        /// <summary>A field's place under the batch's columns: its name, under its parent's.</summary>
        public static string Named(string? path, string name) => path is null ? name : $"{path}.{name}";

        /// <summary>
        /// Dynamic mode: the accessor of a field, whose CLR type is <see cref="ArrowTypeMap.GetClrTypeFromField"/>'s
        /// answer. There is no second table here: one written by hand took a decimal for a UUID,
        /// because Decimal128Type derives from FixedSizeBinaryType, and every timestamp for a DateTime.
        /// </summary>
        public static TypeAccessor CreateFromField(Field field) => field.DataType switch
        {
            MapType mt => new MapTypeAccessor(typeof(object), mt),
            StructType st => new DynamicStructTypeAccessor(st),
            ListType lt => new ListTypeAccessor(typeof(object), lt),
            _ => new FieldTypeAccessor(field),
        };
    }

    /// <summary>
    /// A scalar, in either mode: a value is written by <see cref="ArrowTypeMap.CompileAppender"/>, the writing every
    /// step shares, so a value takes the column's type or widens to it without loss, and any other is refused
    /// naming the column. A conversion of its own here wrote what the others refused.
    /// </summary>
    internal sealed class FieldTypeAccessor(Field field) : TypeAccessor
    {
        public override IArrowArrayBuilder CreateBuilder(MemoryAllocator? allocator, CapacityInfo? capacity)
            => ArrowTypeMap.CompileAppender(field);

        public override void Append(object? value, IArrowArrayBuilder builder) => ((ArrowAppender)builder).Append(value);

        public override IArrowArray Build(IArrowArrayBuilder builder) => ((ArrowAppender)builder).Build();
    }

    /// <summary>
    /// An enum member: its value is the integer it is declared over, which the column's appender then writes as
    /// it writes any integer. The appender takes no enum: an enum is no integer to a type test.
    /// </summary>
    internal sealed class EnumTypeAccessor : TypeAccessor
    {
        private readonly Field _field;
        private readonly Func<object, object> _integer;

        public EnumTypeAccessor(Field field, Type enumType)
        {
            _field = field;
            var value = Expression.Parameter(typeof(object), "value");
            var integer = Expression.Convert(Expression.Convert(value, enumType), Enum.GetUnderlyingType(enumType));
            _integer = Expression.Lambda<Func<object, object>>(Expression.Convert(integer, typeof(object)), value).Compile();
        }

        public override IArrowArrayBuilder CreateBuilder(MemoryAllocator? allocator, CapacityInfo? capacity)
            => ArrowTypeMap.CompileAppender(_field);

        public override void Append(object? value, IArrowArrayBuilder builder)
            => ((ArrowAppender)builder).Append(value is null ? null : _integer(value));

        public override IArrowArray Build(IArrowArrayBuilder builder) => ((ArrowAppender)builder).Build();
    }

    internal abstract class StructTypeAccessorBase : TypeAccessor
    {
        public abstract List<TypeAccessor> ChildAccessors { get; }
        public abstract List<IArrowArrayBuilder> CreateChildBuilders(MemoryAllocator? allocator, CapacityInfo? capacity);
        public abstract void AppendChildren(object value, List<IArrowArrayBuilder> builders);
    }

    /// <summary>
    /// An object written as a struct, or as a batch's columns at the top: each field binds to the public property of
    /// its name, and the field's accessor writes the property's value. A field with no property, or a property with
    /// no field, is refused naming it when the accessor is built, never written as nulls or left out.
    /// </summary>
    internal class StructTypeAccessor : StructTypeAccessorBase
    {
        private readonly StructType _structType;
        private readonly string[] _names;
        private readonly Func<object, object?>[] _getters;
        public override List<TypeAccessor> ChildAccessors { get; }

        /// <param name="path">The struct's own place under the batch's columns, null for the batch itself.</param>
        /// <param name="structType">The struct's type; null for the batch itself, whose fields it is made of.</param>
        public StructTypeAccessor(Type type, IReadOnlyList<Field> fields, string? path, StructType? structType = null)
        {
            _structType = structType ?? new StructType(fields.ToList());
            var properties = type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(p => p.GetIndexParameters().Length == 0)
                .ToDictionary(p => p.Name, StringComparer.Ordinal);

            foreach (var name in properties.Keys.Where(name => !fields.Any(f => f.Name == name)))
                throw new InvalidOperationException($"Property '{Named(path, name)}' of {type.Name} has no field in the schema.");

            var bound = fields.Select(field => properties.TryGetValue(field.Name, out var property)
                ? (field, property)
                : throw new InvalidOperationException($"Field '{Named(path, field.Name)}' of the schema names no property of {type.Name}.")).ToArray();

            _names = bound.Select(b => b.field.Name).ToArray();
            ChildAccessors = bound.Select(b => TypeAccessor.For(b.property.PropertyType, b.field, path)).ToList();
            _getters = bound.Select(b => CompileGetter(type, b.property)).ToArray();
        }

        private static Func<object, object?> CompileGetter(Type type, PropertyInfo property)
        {
            var value = Expression.Parameter(typeof(object), "value");
            var read = Expression.Property(Expression.Convert(value, type), property);
            return Expression.Lambda<Func<object, object?>>(Expression.Convert(read, typeof(object)), value).Compile();
        }

        internal static CapacityInfo GetOrAddChildInfo(CapacityInfo parent, string name)
        {
            if (!parent.Children.TryGetValue(name, out var child))
            {
                child = new CapacityInfo();
                parent.Children[name] = child;
            }
            return child;
        }

        public override void CollectCapacity(object? value, CapacityInfo info)
        {
            if (value == null) return;
            info.Count++;
            for (var i = 0; i < _getters.Length; i++)
                ChildAccessors[i].CollectCapacity(_getters[i](value), GetOrAddChildInfo(info, _names[i]));
        }

        public override IArrowArrayBuilder CreateBuilder(MemoryAllocator? allocator, CapacityInfo? capacity)
            => new StructArrayManualBuilder(_structType, ChildAccessors, CreateChildBuilders(allocator, capacity), this, capacity?.Count ?? 0);

        public override List<IArrowArrayBuilder> CreateChildBuilders(MemoryAllocator? allocator, CapacityInfo? capacity)
        {
            var builders = new List<IArrowArrayBuilder>(ChildAccessors.Count);
            for (int i = 0; i < ChildAccessors.Count; i++)
            {
                CapacityInfo? childCap = null;
                capacity?.Children.TryGetValue(_names[i], out childCap);
                builders.Add(ChildAccessors[i].CreateBuilder(allocator, childCap));
            }
            return builders;
        }

        public override void AppendChildren(object value, List<IArrowArrayBuilder> builders)
        {
            for (var i = 0; i < _getters.Length; i++)
            {
                try
                {
                    ChildAccessors[i].Append(_getters[i](value), builders[i]);
                }
                catch (ArrowValueException fault)
                {
                    // A scalar child's appender names the child already; a struct or a list names what lies under it.
                    throw ChildAccessors[i] is FieldTypeAccessor or EnumTypeAccessor ? fault : fault.Under(_names[i]);
                }
            }
        }

        public override void Append(object? value, IArrowArrayBuilder builder)
        {
            ((StructArrayManualBuilder)builder).AppendValue(value);
        }

        public override IArrowArray Build(IArrowArrayBuilder builder) => ((StructArrayManualBuilder)builder).Build();
    }


    private class ListTypeAccessor : TypeAccessor
    {
        private readonly Type _type;
        private readonly ListType _listType;
        private readonly TypeAccessor _elementAccessor;

        /// <param name="path">The list's place under the batch's columns, to name a refusal under it.</param>
        public ListTypeAccessor(Type type, ListType listType, string? path = null)
        {
            _type = type;
            _listType = listType;

            // The element accessor must keep the CLR element type when the collection is typed.
            // Resolving it from the Arrow type alone hands a struct element to the dictionary-shaped
            // DynamicStructTypeAccessor, which appends nothing for a POCO: the StructArray then
            // reports the right length over empty children, and reading it throws out of range.
            var elementType = GetElementType(type);
            _elementAccessor = elementType is not null && elementType != typeof(object)
                ? TypeAccessor.For(elementType, listType.ValueField, path)
                : TypeAccessor.CreateFromField(listType.ValueField);
        }

        /// <summary>Element type of a typed collection; null in dynamic mode, where there is none.</summary>
        private static Type? GetElementType(Type collectionType)
        {
            if (collectionType.IsArray) return collectionType.GetElementType();
            var enumerable = collectionType.IsGenericType && collectionType.GetGenericTypeDefinition() == typeof(IEnumerable<>)
                ? collectionType
                : collectionType.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IEnumerable<>));
            return enumerable?.GetGenericArguments()[0];
        }

        public override void CollectCapacity(object? value, CapacityInfo info)
        {
            // A value that is no sequence is refused where it is appended.
            if (value is not IEnumerable enumerable || value is string) return;
            info.Count++;
            var elementInfo = GetOrAddChildInfo(info, "_items");
            foreach (var item in enumerable)
            {
                _elementAccessor.CollectCapacity(item, elementInfo);
            }
        }

        internal static CapacityInfo GetOrAddChildInfo(CapacityInfo parent, string name)
        {
            if (!parent.Children.TryGetValue(name, out var child))
            {
                child = new CapacityInfo();
                parent.Children[name] = child;
            }
            return child;
        }

        public override IArrowArrayBuilder CreateBuilder(MemoryAllocator? allocator, CapacityInfo? capacity)
        {
            CapacityInfo? elementCap = null;
            capacity?.Children.TryGetValue("_items", out elementCap);
            var valueBuilder = _elementAccessor.CreateBuilder(allocator, elementCap);
            return new ListArrayManualBuilder(_listType, valueBuilder, _elementAccessor, capacity?.Count ?? 0);
        }

        public override void Append(object? value, IArrowArrayBuilder builder)
        {
            ((ListArrayManualBuilder)builder).AppendValue(value);
        }

        public override IArrowArray Build(IArrowArrayBuilder builder) => ((ListArrayManualBuilder)builder).Build();
    }

    private class MapTypeAccessor : TypeAccessor
    {
        private readonly Type _type;
        private readonly MapType _mapType;
        private readonly TypeAccessor _keyAccessor;
        private readonly TypeAccessor _valueAccessor;

        /// <param name="path">The map's place under the batch's columns, to name a refusal under it.</param>
        public MapTypeAccessor(Type type, MapType mapType, string? path = null)
        {
            _type = type;
            _mapType = mapType;

            // A typed dictionary's key and value keep their CLR types, as a typed list's element does: an enum
            // or an object reached through the field alone would be refused, or taken for a dictionary.
            var entry = type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IDictionary<,>)
                ? type
                : type.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IDictionary<,>));
            _keyAccessor = entry is null
                ? TypeAccessor.CreateFromField(mapType.KeyField)
                : TypeAccessor.For(entry.GetGenericArguments()[0], mapType.KeyField, path);
            _valueAccessor = entry is null
                ? TypeAccessor.CreateFromField(mapType.ValueField)
                : TypeAccessor.For(entry.GetGenericArguments()[1], mapType.ValueField, path);
        }

        public override void CollectCapacity(object? value, CapacityInfo info)
        {
            if (value == null) return;
            info.Count++;
            var dict = (IDictionary)value;
            var keyInfo = GetOrAddChildInfo(info, "_keys");
            var valInfo = GetOrAddChildInfo(info, "_values");
            foreach (DictionaryEntry entry in dict)
            {
                _keyAccessor.CollectCapacity(entry.Key, keyInfo);
                _valueAccessor.CollectCapacity(entry.Value, valInfo);
            }
        }

        internal static CapacityInfo GetOrAddChildInfo(CapacityInfo parent, string name)
        {
            if (!parent.Children.TryGetValue(name, out var child))
            {
                child = new CapacityInfo();
                parent.Children[name] = child;
            }
            return child;
        }

        public override IArrowArrayBuilder CreateBuilder(MemoryAllocator? allocator, CapacityInfo? capacity)
        {
            CapacityInfo? keyCap = null;
            CapacityInfo? valCap = null;
            capacity?.Children.TryGetValue("_keys", out keyCap);
            capacity?.Children.TryGetValue("_values", out valCap);
            var keyBuilder = _keyAccessor.CreateBuilder(allocator, keyCap);
            var valueBuilder = _valueAccessor.CreateBuilder(allocator, valCap);
            return new MapArrayManualBuilder(_mapType, keyBuilder, valueBuilder, _keyAccessor, _valueAccessor, capacity?.Count ?? 0);
        }

        public override void Append(object? value, IArrowArrayBuilder builder)
        {
            ((MapArrayManualBuilder)builder).AppendValue(value);
        }

        public override IArrowArray Build(IArrowArrayBuilder builder) => ((MapArrayManualBuilder)builder).Build();
    }

    private class ListArrayManualBuilder : IArrowArrayBuilder
    {
        private readonly ListType _type;
        private readonly IArrowArrayBuilder _valueBuilder;
        private readonly TypeAccessor _elementAccessor;
        private readonly List<int> _offsets = new() { 0 };
        private readonly List<bool> _validity = new();
        private int _nullCount;

        public ListArrayManualBuilder(ListType type, IArrowArrayBuilder valueBuilder, TypeAccessor elementAccessor, int initialCapacity)
        {
            _type = type;
            _valueBuilder = valueBuilder;
            _elementAccessor = elementAccessor;
            _offsets = new List<int>(initialCapacity + 1) { 0 };
            _validity = new List<bool>(initialCapacity);
        }

        public void AppendValue(object? value)
        {
            if (value == null) { AppendNull(); }
            else
            {
                // A text is a sequence of chars to .NET: read as one, "x" would write the list [120].
                if (value is string) throw new InvalidCastException("A text is not a list.");
                var enumerable = (IEnumerable)value;
                int count = 0;
                foreach (var item in enumerable)
                {
                    _elementAccessor.Append(item, _valueBuilder);
                    count++;
                }
                _offsets.Add(_offsets.Last() + count);
                _validity.Add(true);
            }
        }

        public void AppendNull()
        {
            _validity.Add(false);
            _nullCount++;
            _offsets.Add(_offsets.Last());
        }

        public IArrowArray Build()
        {
            int length = _validity.Count;
            var values = _elementAccessor.Build(_valueBuilder);
            var offsetBuf = new ArrowBuffer.Builder<int>(_offsets.Count).AppendRange(_offsets).Build();
            var validBuf = new byte[(length + 7) / 8];
            for (int i = 0; i < length; i++) if (_validity[i]) validBuf[i / 8] |= (byte)(1 << (i % 8));
            var validBuilder = new ArrowBuffer.Builder<byte>((length + 7) / 8).AppendRange(validBuf);
            return new ListArray(_type, length, offsetBuf, values, validBuilder.Build(), _nullCount);
        }

        public void Clear() { _validity.Clear(); _offsets.Clear(); _offsets.Add(0); _nullCount = 0; }
        public int Length => _validity.Count;
    }

    private class MapArrayManualBuilder : IArrowArrayBuilder
    {
        private readonly MapType _type;
        private readonly IArrowArrayBuilder _keyBuilder;
        private readonly IArrowArrayBuilder _valueBuilder;
        private readonly TypeAccessor _keyAccessor;
        private readonly TypeAccessor _valueAccessor;
        private readonly List<int> _offsets = new() { 0 };
        private readonly List<bool> _validity = new();
        private int _nullCount;

        public MapArrayManualBuilder(MapType type, IArrowArrayBuilder keyBuilder, IArrowArrayBuilder valueBuilder, TypeAccessor keyAccessor, TypeAccessor valueAccessor, int initialCapacity)
        {
            _type = type;
            _keyBuilder = keyBuilder;
            _valueBuilder = valueBuilder;
            _keyAccessor = keyAccessor;
            _valueAccessor = valueAccessor;
            _offsets = new List<int>(initialCapacity + 1) { 0 };
            _validity = new List<bool>(initialCapacity);
        }

        public void AppendValue(object? value)
        {
            if (value == null) { AppendNull(); }
            else
            {
                var dict = (IDictionary)value;
                int count = 0;
                foreach (DictionaryEntry entry in dict)
                {
                    _keyAccessor.Append(entry.Key, _keyBuilder);
                    _valueAccessor.Append(entry.Value, _valueBuilder);
                    count++;
                }
                _offsets.Add(_offsets.Last() + count);
                _validity.Add(true);
            }
        }

        public void AppendNull()
        {
            _validity.Add(false);
            _nullCount++;
            _offsets.Add(_offsets.Last());
        }

        public IArrowArray Build()
        {
            int length = _validity.Count;
            var keys = _keyAccessor.Build(_keyBuilder);
            var values = _valueAccessor.Build(_valueBuilder);
            var offsetBuf = new ArrowBuffer.Builder<int>(_offsets.Count).AppendRange(_offsets).Build();
            var validBuf = new byte[(length + 7) / 8];
            for (int i = 0; i < length; i++) if (_validity[i]) validBuf[i / 8] |= (byte)(1 << (i % 8));
            var validBuilder = new ArrowBuffer.Builder<byte>((length + 7) / 8).AppendRange(validBuf);

            // MapArray expects a StructArray as its items
            var structType = new StructType(new[] { _type.KeyField, _type.ValueField });
            var structArray = new StructArray(structType, keys.Length, new[] { keys, values }, ArrowBuffer.Empty, 0);

            return new MapArray(_type, length, offsetBuf, structArray, validBuilder.Build(), _nullCount);
        }

        public void Clear() { _validity.Clear(); _offsets.Clear(); _offsets.Add(0); _nullCount = 0; }
        public int Length => _validity.Count;
    }

    internal class StructArrayManualBuilder : IArrowArrayBuilder
    {
        private readonly StructType _type;
        private readonly List<TypeAccessor> _accessors;
        private readonly List<IArrowArrayBuilder> _builders;
        private readonly StructTypeAccessorBase _parentAccessor;
        private readonly List<bool> _validity = new();
        private int _nullCount;

        public StructArrayManualBuilder(StructType type, List<TypeAccessor> accessors, List<IArrowArrayBuilder> builders, StructTypeAccessorBase parentAccessor, int initialCapacity)
        {
            _type = type;
            _accessors = accessors;
            _builders = builders;
            _parentAccessor = parentAccessor;
            _validity = new List<bool>(initialCapacity);
        }

        public void AppendValue(object? value)
        {
            if (value == null) { AppendNull(); }
            else
            {
                _validity.Add(true);
                _parentAccessor.AppendChildren(value, _builders);
            }
        }

        public void AppendNull()
        {
            _validity.Add(false);
            _nullCount++;
            for (int i = 0; i < _accessors.Count; i++) ArrowSerializer.AppendNull(_builders[i]);
        }

        public IArrowArray Build()
        {
            int length = _validity.Count;
            var children = _accessors.Select((a, i) => a.Build(_builders[i])).ToList();
            var validBuf = new byte[(length + 7) / 8];
            for (int i = 0; i < length; i++) if (_validity[i]) validBuf[i / 8] |= (byte)(1 << (i % 8));
            var validBuilder = new ArrowBuffer.Builder<byte>((length + 7) / 8).AppendRange(validBuf);
            return new StructArray(_type, length, children, validBuilder.Build(), _nullCount);
        }

        public void Clear() { _validity.Clear(); _nullCount = 0; }
        public int Length => _validity.Count;
    }
}
