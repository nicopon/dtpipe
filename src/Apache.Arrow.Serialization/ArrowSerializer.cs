using System.Collections;
using System.Collections.Concurrent;
using System.Linq.Expressions;
using System.Reflection;
using System.Text.Json.Nodes;
using Apache.Arrow.Serialization.Internal;
using Apache.Arrow.Serialization.Mapping;
using Apache.Arrow.Serialization.Reflection;
using Apache.Arrow.Types;

namespace Apache.Arrow.Serialization;

/// <summary>
/// Writes objects as a batch: each row gives the cell of every field, by property for an object and by key for a
/// dictionary or a JSON object, and the field's appender (<see cref="ArrowTypeMap.CompileAppender"/>) writes it.
/// </summary>
public static class ArrowSerializer
{
    // The columns of an object's type are its properties, so they are compiled once. Those of a dictionary or a JSON
    // object are the keys of the first item, so a type of theirs is never kept here: the next call has keys of its own.
    private static readonly ConcurrentDictionary<Type, Columns> ByType = new();

    /// <summary>
    /// The items as one batch. An object's type gives the schema: a field per public property, in the order of
    /// their names, of the type <see cref="ArrowTypeMap.GetLogicalType(Type)"/> names for it. A dictionary or a
    /// JSON object takes its schema from the first item.
    /// </summary>
    public static RecordBatch Serialize<T>(IEnumerable<T> data)
    {
        var items = data as ICollection<T> ?? data.ToList();
        return Write(items, IsKeyed(typeof(T))
            ? Columns.ByKey(new Schema(ArrowReflectionEngine.GetSchema(FirstKeys(items)).FieldsList, null))
            : ByType.GetOrAdd(typeof(T), static type => Columns.ByProperty(type, ArrowReflectionEngine.GetSchema(type))));
    }

    /// <summary>
    /// The items as one batch of <paramref name="schema"/>, each column written at its field's type through
    /// <see cref="ArrowTypeMap.CompileAppender"/>: a value of the field's type or one that widens to it without
    /// loss enters, any other is refused with an <see cref="ArrowValueException"/> naming the field. An object's
    /// properties bind to the fields by name, a nested object's to its struct's fields: a field with no property,
    /// or a property with no field, is refused naming it.
    /// </summary>
    /// <exception cref="InvalidOperationException">The schema and the type do not name the same members.</exception>
    public static RecordBatch Serialize<T>(IEnumerable<T> data, Schema schema)
        => Write(data as ICollection<T> ?? data.ToList(), IsKeyed(typeof(T)) ? Columns.ByKey(schema) : Columns.ByProperty(typeof(T), schema));

    /// <summary>
    /// <see cref="Serialize{T}(IEnumerable{T})"/> run on the thread pool (<c>Task.Run</c>):
    /// the work is the synchronous serialization, moved off the caller's thread, not an asynchronous read.
    /// </summary>
    public static Task<RecordBatch> SerializeAsync<T>(IEnumerable<T> data)
        => Task.Run(() => Serialize(data));

    /// <summary>
    /// <see cref="Serialize{T}(IEnumerable{T}, Schema)"/> run on the thread pool
    /// (<c>Task.Run</c>): the work is the synchronous serialization, moved off the
    /// caller's thread, not an asynchronous read.
    /// </summary>
    /// <exception cref="InvalidOperationException">The schema and the type do not name the same members.</exception>
    public static Task<RecordBatch> SerializeAsync<T>(IEnumerable<T> data, Schema schema)
        => Task.Run(() => Serialize(data, schema));

    private static RecordBatch Write<T>(ICollection<T> items, Columns columns)
    {
        var appenders = columns.Cells.Appenders();
        foreach (var appender in appenders) appender.Reserve(items.Count);

        var cells = new object?[appenders.Length];
        long record = 0;
        foreach (var item in items)
        {
            record++;
            try
            {
                columns.Cells.Read(item!, cells);
                for (var i = 0; i < appenders.Length; i++) appenders[i].Append(cells[i]);
            }
            catch (ArrowValueException fault)
            {
                throw fault.AtRecord(record);
            }
        }

        return new RecordBatch(columns.Schema, appenders.Select(a => a.Build()).ToArray(), items.Count);
    }

    // An item of no type of its own, or one whose keys are its fields.
    private static bool IsKeyed(Type type)
        => type == typeof(object) || type == typeof(JsonObject) || typeof(IDictionary).IsAssignableFrom(type);

    private static Dictionary<string, object?> FirstKeys<T>(IEnumerable<T> items)
    {
        object first = items.FirstOrDefault(item => item is not null)
            ?? throw new InvalidOperationException("Cannot infer schema from empty/null dynamic collection.");
        return Keyed(first)
            ?? throw new NotSupportedException($"Dynamic type {first.GetType().Name} is not supported. Use ExpandoObject or JsonObject.");
    }

    /// <summary>
    /// The cells of a dictionary or a JSON object under each key as it is written, null for a value that is neither. A
    /// dictionary whose comparer could answer for another spelling is copied: "NAME" is not the field "name".
    /// </summary>
    private static Dictionary<string, object?>? Keyed(object value)
    {
        switch (value)
        {
            case Dictionary<string, object?> map when ReferenceEquals(map.Comparer, EqualityComparer<string>.Default) || ReferenceEquals(map.Comparer, StringComparer.Ordinal):
                return map;
            case IDictionary map:
                var cells = new Dictionary<string, object?>(map.Count);
                foreach (DictionaryEntry entry in map) cells[entry.Key.ToString()!] = entry.Value;
                return cells;
            case IDictionary<string, object?> map:
                return new Dictionary<string, object?>(map);
            case JsonObject json:
                return Keys(json);
            default:
                return null;
        }
    }

    private static Dictionary<string, object?> Keys(JsonObject json) => json.ToDictionary(entry => entry.Key, entry => ValueOf(entry.Value));

    // A JSON value as the CLR value it holds: an object as a dictionary, an array as a list.
    private static object? ValueOf(JsonNode? node)
    {
        if (node is JsonObject json) return Keys(json);
        if (node is JsonArray array) return array.Select(ValueOf).ToList();
        if (node is not JsonValue value) return null;
        if (value.TryGetValue<string>(out var s)) return s;
        if (value.TryGetValue<int>(out var i)) return i;
        if (value.TryGetValue<long>(out var l)) return l;
        if (value.TryGetValue<double>(out var d)) return d;
        if (value.TryGetValue<bool>(out var b)) return b;
        return value.TryGetValue<decimal>(out var m) ? m : value.GetValue<object>();
    }

    /// <summary>The columns of a batch: its schema, and how a row gives the cell of each.</summary>
    private sealed record Columns(Schema Schema, Cells Cells)
    {
        public static Columns ByKey(Schema schema) => new(schema, Cells.ByKey(schema.FieldsList));

        public static Columns ByProperty(Type type, Schema schema) => new(schema, Cells.ByProperty(type, schema.FieldsList, path: null));
    }

    /// <summary>
    /// How a row, or the value of a struct, is written: <see cref="Read"/> takes its cells in the order of the fields,
    /// and each of <see cref="Writing"/> makes the appender of one. It holds no cell, so it serves any number of batches.
    /// </summary>
    private sealed record Cells(Func<ArrowAppender>[] Writing, Action<object, object?[]> Read)
    {
        public ArrowAppender[] Appenders() => System.Array.ConvertAll(Writing, make => make());

        /// <summary>The value's keys are its fields: a field no key names is null, and a key no field names is skipped.</summary>
        public static Cells ByKey(IReadOnlyList<Field> fields)
        {
            var names = fields.Select(f => f.Name).ToArray();
            return new Cells(fields.Select(f => AppenderOf(typeof(object), f, path: null)).ToArray(), (value, cells) =>
            {
                var keyed = Keyed(value) ?? throw new InvalidCastException($"A value of type {value.GetType().Name} is not a struct.");
                for (var i = 0; i < cells.Length; i++) cells[i] = keyed.GetValueOrDefault(names[i]);
            });
        }

        /// <summary>
        /// Each field binds to the public property of its name. A field with no property, or a property with no field, is
        /// refused naming it, never written as nulls or left out.
        /// </summary>
        /// <param name="path">The struct's own place under the batch's columns, null for the batch itself.</param>
        public static Cells ByProperty(Type type, IReadOnlyList<Field> fields, string? path)
        {
            var properties = type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(p => p.GetIndexParameters().Length == 0)
                .ToDictionary(p => p.Name, StringComparer.Ordinal);

            foreach (var name in properties.Keys.Where(name => !fields.Any(f => f.Name == name)))
                throw new InvalidOperationException($"Property '{Named(path, name)}' of {type.Name} has no field in the schema.");

            var bound = fields.Select(field => properties.GetValueOrDefault(field.Name)
                ?? throw new InvalidOperationException($"Field '{Named(path, field.Name)}' of the schema names no property of {type.Name}.")).ToArray();
            var getters = bound.Select(property => Getter(type, property)).ToArray();

            return new Cells(fields.Zip(bound, (field, property) => AppenderOf(property.PropertyType, field, path)).ToArray(), (value, cells) =>
            {
                for (var i = 0; i < getters.Length; i++) cells[i] = getters[i](value);
            });
        }
    }

    /// <summary>
    /// What makes the appender of a member of CLR type <paramref name="type"/> written into <paramref name="field"/>. The
    /// field decides the column; the CLR type only how a value is reached: a struct binds its fields to the type's
    /// properties, and a list or a map carries its element types down. A member of no type of its own
    /// (<see cref="object"/>) is read by the keys of its values.
    /// </summary>
    private static Func<ArrowAppender> AppenderOf(Type type, Field field, string? path)
    {
        var member = Nullable.GetUnderlyingType(type) ?? type;
        var isKeyed = member == typeof(object);
        var place = Named(path, field.Name);
        switch (field.DataType)
        {
            case MapType map:
                {
                    var entry = CollectionTypes.EntryOf(member) ?? [typeof(object), typeof(object)];
                    var (key, value) = (AppenderOf(entry[0], map.KeyField, place), AppenderOf(entry[1], map.ValueField, place));
                    return () => ArrowAppender.Map(field, map, key(), value());
                }
            case StructType structure:
                {
                    var cells = isKeyed ? Cells.ByKey(structure.Fields) : Cells.ByProperty(member, structure.Fields, place);
                    return () => ArrowAppender.Struct(field, structure, cells.Appenders(), cells.Read);
                }
            case ListType list:
                {
                    var item = AppenderOf(CollectionTypes.ElementOf(member) ?? typeof(object), list.ValueField, place);
                    return () => ArrowAppender.List(field, list, item());
                }
            default:
                if (!member.IsEnum) return () => ArrowTypeMap.CompileAppender(field);
                var integer = Integer(member);
                return () => ArrowTypeMap.CompileAppender(field).Of(integer);
        }
    }

    private static string Named(string? path, string name) => path is null ? name : $"{path}.{name}";

    private static Func<object, object?> Getter(Type type, PropertyInfo property)
    {
        var value = Expression.Parameter(typeof(object), "value");
        var read = Expression.Property(Expression.Convert(value, type), property);
        return Expression.Lambda<Func<object, object?>>(Expression.Convert(read, typeof(object)), value).Compile();
    }

    // An enum is the integer it is declared over; the appender takes no enum, which is no integer to a type test.
    private static Func<object, object> Integer(Type enumType)
    {
        var value = Expression.Parameter(typeof(object), "value");
        var integer = Expression.Convert(Expression.Convert(value, enumType), Enum.GetUnderlyingType(enumType));
        return Expression.Lambda<Func<object, object>>(Expression.Convert(integer, typeof(object)), value).Compile();
    }
}
