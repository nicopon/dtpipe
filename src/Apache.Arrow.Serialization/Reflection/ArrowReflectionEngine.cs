using Apache.Arrow.Types;
using System.Collections;
using System.Reflection;

using Apache.Arrow.Serialization.Mapping;

namespace Apache.Arrow.Serialization.Reflection;

public static class ArrowReflectionEngine
{
    public static Schema GetSchema(Type type)
    {
        var fields = GetFields(type, []);
        if (fields.Count == 0) throw new InvalidOperationException($"Type {type.Name} has no serializable properties.");
        return new Schema(fields, null);
    }

    public static Schema GetSchema(IDictionary dict)
    {
        var fields = GetFields(dict);
        if (fields.Count == 0) throw new InvalidOperationException("Dynamic object has no properties.");
        return new Schema(fields, null);
    }

    private static List<Field> GetFields(IDictionary dict)
    {
        var fields = new List<Field>();
        foreach (DictionaryEntry entry in dict)
        {
            var key = entry.Key.ToString()!;
            var value = entry.Value;
            var logicalType = GetLogicalTypeFromValue(value);
            fields.Add(ArrowTypeMap.GetField(key, logicalType, true));
        }
        return fields.OrderBy(f => f.Name, StringComparer.InvariantCulture).ToList();
    }

    public static ArrowTypeResult GetLogicalTypeFromValue(object? value)
    {
        if (value == null) return new ArrowTypeResult(StringType.Default);

        if (value is IDictionary dict)
        {
            return new ArrowTypeResult(new StructType(GetFields(dict)));
        }

        if (value is IEnumerable enumerable && value is not string)
        {
            object? first = null;
            var it = enumerable.GetEnumerator();
            if (it.MoveNext()) first = it.Current;

            var elementLogicalType = GetLogicalTypeFromValue(first);
            return new ArrowTypeResult(new ListType(ArrowTypeMap.GetField("item", elementLogicalType, true)));
        }

        return GetLogicalType(value.GetType());
    }

    /// <param name="type">The type whose properties are the fields.</param>
    /// <param name="within">The types <paramref name="type"/> is held by, up to the one serialized.</param>
    private static List<Field> GetFields(Type type, Type[] within)
    {
        // Described level after level, such a type has no last one: the stack would overflow, which ends the process.
        if (within.Contains(type))
            throw new NotSupportedException($"Type {type.Name} holds itself, directly or through another type, and no struct describes that. Serialize a type without this property.");
        within = [.. within, type];

        var fields = new List<Field>();
        var properties = type.GetProperties(BindingFlags.Public | BindingFlags.Instance).OrderBy(p => p.Name, StringComparer.InvariantCulture).ToArray();

        foreach (var prop in properties)
        {
            var logicalType = GetLogicalType(prop.PropertyType, within);
            bool isNullable = Nullable.GetUnderlyingType(prop.PropertyType) != null || !prop.PropertyType.IsValueType;
            fields.Add(ArrowTypeMap.GetField(prop.Name, logicalType, isNullable));
        }

        return fields;
    }

    public static ArrowTypeResult GetLogicalType(Type type) => GetLogicalType(type, []);

    private static ArrowTypeResult GetLogicalType(Type type, Type[] within)
    {
        if (type == typeof(object) || type == typeof(System.Text.Json.Nodes.JsonObject))
            return new ArrowTypeResult(StringType.Default);

        // A scalar, an enum included, is the map's.
        if (ArrowTypeMap.TryGetLogicalType(type, out var scalar))
            return scalar;

        if (Implements(type, typeof(IDictionary)))
        {
            var keyType = typeof(string);
            var valueType = typeof(object);
            var dictInterface = type.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IDictionary<,>));

            if (dictInterface != null)
            {
                var args = dictInterface.GetGenericArguments();
                if (args.Length > 0) keyType = args[0];
                if (args.Length > 1) valueType = args[1];
            }

            return new ArrowTypeResult(new MapType(
                ArrowTypeMap.GetField("key", GetLogicalType(keyType, within), false),
                ArrowTypeMap.GetField("value", GetLogicalType(valueType, within), true),
                false));
        }

        if (type != typeof(string) && Implements(type, typeof(IEnumerable)))
        {
            Type? elementType = null;
            if (type.IsArray) elementType = type.GetElementType();
            else if (type.IsGenericType) elementType = type.GetGenericArguments()[0];
            else
            {
                var enu = type.GetInterfaces().FirstOrDefault(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IEnumerable<>));
                if (enu != null) elementType = enu.GetGenericArguments()[0];
            }

            return new ArrowTypeResult(new ListType(ArrowTypeMap.GetField("item", GetLogicalType(elementType ?? typeof(object), within), true)));
        }

        if (!type.IsPrimitive && !type.IsValueType || (type.IsValueType && !type.IsPrimitive && !type.IsEnum))
        {
            return new ArrowTypeResult(new StructType(GetFields(type, within)));
        }

        throw new NotSupportedException($"Type {type.FullName} is not supported.");
    }

    // Whether the type implements the interface, the interface itself excluded.
    private static bool Implements(Type type, Type @interface) => System.Array.IndexOf(type.GetInterfaces(), @interface) >= 0;
}
