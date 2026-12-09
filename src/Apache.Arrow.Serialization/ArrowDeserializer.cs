using Apache.Arrow;
using Apache.Arrow.Types;
using Apache.Arrow.Serialization.Mapping;
using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Linq.Expressions;
using System.Reflection;

namespace Apache.Arrow.Serialization;

/// <summary>
/// Reads a batch back into objects. Each column binds to the settable public property of its name, a struct's
/// fields to a nested object's properties the same way, and each cell reads as
/// <see cref="ArrowTypeMap.CompileValueReader"/> reads it. A property takes the value as that reading gives it:
/// of the type <see cref="ArrowTypeMap.GetClrTypeFromField"/> names, or its <see cref="Nullable{T}"/> form; an
/// enum from the integer it is declared over; an object from a struct; an array, a <see cref="List{T}"/>, a
/// <see cref="HashSet{T}"/> or an interface a list implements from a list; a <see cref="Dictionary{TKey, TValue}"/>
/// or an interface it implements from a map. Nothing else converts a value.
/// </summary>
public static class ArrowDeserializer
{
    private static readonly ConcurrentDictionary<Type, Shape> _shapes = new();

    /// <summary>
    /// The rows of <paramref name="recordBatch"/>, one <typeparamref name="T"/> each. A null cell sets a property
    /// that holds a null to null, and leaves any other as the constructor set it.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// A column names no settable property, a settable property has no column, or a column's reading does not fit
    /// its property: raised before a row is read, naming the column.
    /// </exception>
    /// <exception cref="ArrowValueException">A cell the reading refuses, or a null under an element that holds none, naming the column and the record.</exception>
    public static IEnumerable<T> Deserialize<T>(RecordBatch recordBatch) where T : new()
    {
        ArgumentNullException.ThrowIfNull(recordBatch);
        var columns = Bind(typeof(T), recordBatch.Schema.FieldsList, path: null);
        var readers = columns.Select(c => ArrowTypeMap.CompileValueReader(recordBatch.Column(c.Index), c.Field)).ToArray();
        return Rows<T>(_shapes.GetOrAdd(typeof(T), Shape.Of), columns, readers, recordBatch.Length);
    }

    public static async IAsyncEnumerable<T> DeserializeAsync<T>(RecordBatch recordBatch) where T : new()
    {
        await Task.Yield();
        foreach (var item in Deserialize<T>(recordBatch))
        {
            yield return item;
        }
    }

    private static IEnumerable<T> Rows<T>(Shape shape, Member[] columns, Func<int, object?>[] readers, int length)
    {
        for (var row = 0; row < length; row++)
        {
            var item = shape.Create();
            try
            {
                for (var i = 0; i < columns.Length; i++)
                    columns[i].Assign(item, readers[i](row));
            }
            catch (ArrowValueException fault)
            {
                throw fault.AtRecord(row + 1);
            }
            yield return (T)item;
        }
    }

    /// <summary>A field bound to the property of its name, and how a value read from it enters the property.</summary>
    private sealed class Member(int index, Field field, Action<object, object?> set, Func<object, object?> convert, bool holdsNull)
    {
        public int Index { get; } = index;
        public Field Field { get; } = field;

        public void Assign(object item, object? value)
        {
            if (value is not null) set(item, convert(value));
            else if (holdsNull) set(item, null);
        }
    }

    /// <summary>
    /// Binds <paramref name="fields"/> to the settable properties of <paramref name="type"/> by name, both ways:
    /// a field with no property, or a property with no field, is refused naming it.
    /// </summary>
    private static Member[] Bind(Type type, IReadOnlyList<Field> fields, string? path)
    {
        var shape = _shapes.GetOrAdd(type, Shape.Of);

        foreach (var name in shape.Setters.Keys.Where(name => !fields.Any(f => f.Name == name)))
            throw new InvalidOperationException($"Property '{Named(path, name)}' of {type.Name} has no column to read from.");

        return fields.Select((field, index) =>
        {
            var column = Named(path, field.Name);
            if (!shape.Setters.TryGetValue(field.Name, out var property))
                throw new InvalidOperationException($"Column '{column}' names no settable property of {type.Name}.");
            return new Member(index, field, property.Set, Convert(property.Type, field, column), HoldsNull(property.Type));
        }).ToArray();
    }

    /// <summary>
    /// How a value the canonical reading gives for <paramref name="field"/>, never null, enters a member of type
    /// <paramref name="target"/>. A target the reading does not fit is refused naming the column.
    /// </summary>
    private static Func<object, object?> Convert(Type target, Field field, string column)
    {
        var type = Nullable.GetUnderlyingType(target) ?? target;
        if (type == typeof(object)) return value => value;

        if (!ArrowTypeMap.HasValueReading(field.DataType))
            throw new InvalidOperationException($"Column '{column}' is {ArrowTypeMap.Spell(field.DataType)}, an Arrow type with no reading.");

        switch (field.DataType)
        {
            // An object of properties: a scalar of the map, or a type with nothing to construct, is none.
            case StructType when ArrowTypeMap.TryGetLogicalType(type, out _) || (!type.IsValueType && type.GetConstructor(Type.EmptyTypes) is null):
                throw Unfit(column, field, target);
            case StructType st:
                return Struct(type, st, column);
            // Before ListType: a map derives from it.
            case MapType mt:
                return Map(type, field, mt, column);
            case ListType lt:
                return List(type, field, lt.ValueField, column);
            case FixedSizeListType lt:
                return List(type, field, lt.ValueField, column);
        }

        var read = ArrowTypeMap.GetClrTypeFromField(field);
        if (type.IsEnum && Enum.GetUnderlyingType(type) == read)
            return value => Enum.ToObject(type, value);
        if (type == read)
            return value => value;
        throw Unfit(column, field, target);
    }

    private static Func<object, object?> Struct(Type type, StructType structType, string column)
    {
        var shape = _shapes.GetOrAdd(type, Shape.Of);
        var members = Bind(type, structType.Fields, column);
        return value =>
        {
            var cells = (IReadOnlyDictionary<string, object?>)value;
            var item = shape.Create();
            foreach (var member in members)
                member.Assign(item, cells[member.Field.Name]);
            return item;
        };
    }

    private static Func<object, object?> List(Type type, Field field, Field element, string column)
    {
        var items = type.IsArray ? type.GetElementType()
            : type.IsGenericType && type.GetGenericTypeDefinition() == typeof(HashSet<>) ? type.GetGenericArguments()[0]
            : Enumerated(type) is { } e && type.IsAssignableFrom(typeof(List<>).MakeGenericType(e)) ? e
            : null;
        if (items is null) throw Unfit(column, field, type);

        var each = Element(items, element, column);
        var build = type.IsArray ? nameof(Collections.Array)
            : type.IsGenericType && type.GetGenericTypeDefinition() == typeof(HashSet<>) ? nameof(Collections.Set)
            : nameof(Collections.List);
        return (Func<object, object?>)Collections.For(build, items).Invoke(null, [each])!;
    }

    private static Func<object, object?> Map(Type type, Field field, MapType mapType, string column)
    {
        var entry = type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IDictionary<,>)
            ? type
            : type.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IDictionary<,>));
        var arguments = entry?.GetGenericArguments();
        if (arguments is null || !type.IsAssignableFrom(typeof(Dictionary<,>).MakeGenericType(arguments)))
            throw Unfit(column, field, type);

        var key = Convert(arguments[0], mapType.KeyField, column);
        var value = Element(arguments[1], mapType.ValueField, column);
        return (Func<object, object?>)Collections.For(nameof(Collections.Map), arguments).Invoke(null, [key, value])!;
    }

    /// <summary>An element of a list or a value of a map: a null enters only an element type that holds one.</summary>
    private static Func<object?, object?> Element(Type type, Field field, string column)
    {
        var convert = Convert(type, field, column);
        if (HoldsNull(type)) return value => value is null ? null : convert(value);
        return value => value is null
            ? throw new ArrowValueException(column, field.DataType, $"a null under {type.Name}")
            : convert(value);
    }

    private static Type? Enumerated(Type type)
    {
        var enumerable = type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IEnumerable<>)
            ? type
            : type.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IEnumerable<>));
        return enumerable?.GetGenericArguments()[0];
    }

    private static bool HoldsNull(Type type) => !type.IsValueType || Nullable.GetUnderlyingType(type) is not null;

    private static string Named(string? path, string name) => path is null ? name : $"{path}.{name}";

    private static InvalidOperationException Unfit(string column, Field field, Type target)
        => new($"Column '{column}' is {ArrowTypeMap.Spell(field.DataType)}, which does not read into {target.Name}.");

    /// <summary>The collections a list or a map reads into, built from the canonical reading's values.</summary>
    private static class Collections
    {
        public static MethodInfo For(string name, params Type[] arguments)
            => typeof(Collections).GetMethod(name, BindingFlags.Public | BindingFlags.Static)!.MakeGenericMethod(arguments);

        public static Func<object, object?> Array<TItem>(Func<object?, object?> each) => value =>
        {
            var items = (List<object?>)value;
            var array = new TItem[items.Count];
            for (var i = 0; i < array.Length; i++) array[i] = (TItem)each(items[i])!;
            return array;
        };

        public static Func<object, object?> List<TItem>(Func<object?, object?> each) => value =>
        {
            var items = (List<object?>)value;
            var list = new List<TItem>(items.Count);
            foreach (var item in items) list.Add((TItem)each(item)!);
            return list;
        };

        public static Func<object, object?> Set<TItem>(Func<object?, object?> each) => value =>
        {
            var items = (List<object?>)value;
            var set = new HashSet<TItem>(items.Count);
            foreach (var item in items) set.Add((TItem)each(item)!);
            return set;
        };

        public static Func<object, object?> Map<TKey, TValue>(Func<object, object?> key, Func<object?, object?> each) where TKey : notnull => value =>
        {
            var entries = (IDictionary)value;
            var map = new Dictionary<TKey, TValue>(entries.Count);
            foreach (DictionaryEntry entry in entries) map[(TKey)key(entry.Key)!] = (TValue)each(entry.Value)!;
            return map;
        };
    }

    /// <summary>A type's constructor and its settable public properties, resolved once.</summary>
    private sealed class Shape
    {
        private Shape(Func<object> create, Dictionary<string, (Type Type, Action<object, object?> Set)> setters)
        {
            Create = create;
            Setters = setters;
        }

        public Func<object> Create { get; }
        public Dictionary<string, (Type Type, Action<object, object?> Set)> Setters { get; }

        /// <summary>The shape of <paramref name="type"/>, which the caller has made sure can be constructed.</summary>
        public static Shape Of(Type type)
        {
            var create = Expression.Lambda<Func<object>>(Expression.Convert(Expression.New(type), typeof(object))).Compile();
            var setters = type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(p => p.GetIndexParameters().Length == 0 && p.SetMethod is { IsPublic: true })
                .ToDictionary(p => p.Name, p => (p.PropertyType, Setter(type, p)), StringComparer.Ordinal);
            return new Shape(create, setters);
        }

        private static Action<object, object?> Setter(Type type, PropertyInfo property)
        {
            // A boxed struct is written in place by reflection; a compiled setter would write a copy.
            if (type.IsValueType) return property.SetValue;

            var item = Expression.Parameter(typeof(object), "item");
            var value = Expression.Parameter(typeof(object), "value");
            var assign = Expression.Assign(Expression.Property(Expression.Convert(item, type), property), Expression.Convert(value, property.PropertyType));
            return Expression.Lambda<Action<object, object?>>(assign, item, value).Compile();
        }
    }
}
