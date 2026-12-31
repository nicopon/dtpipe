using Apache.Arrow;
using Apache.Arrow.Serialization.Mapping;
using DtPipe.Transformers.Abstract;
using Jint;
using Jint.Native;
using Jint.Native.Error;
using Jint.Native.Object;
using Jint.Runtime;
using Jint.Runtime.Descriptors;
using JsTypes = Jint.Runtime.Types;

namespace DtPipe.Transformers.Services;

internal interface IRowObjectView
{
    bool HasOverrides { get; }
}

/// <summary>
/// What both row views refuse. A transformer hands a script the same view from row to row, and a write
/// to a column is cleared when the view moves, but extensibility taken away from the view would stay on
/// it for the next row. Each view throws a <c>TypeError</c> naming the operation rather than answering
/// false, so <c>Reflect.preventExtensions</c> fails as loudly as <c>Object.preventExtensions</c>,
/// <c>Object.seal</c> and <c>Object.freeze</c>. A prototype set on the view is not refused (Jint lets no
/// type outside it override <c>SetPrototypeOf</c>): the view takes <c>Object.prototype</c> back each time
/// it moves, so the change lasts for its row only, as a write to a column does.
/// </summary>
internal static class RowViewRefusals
{
    public static JavaScriptException PreventExtensions(Engine engine)
        => new(engine.Intrinsics.TypeError, "Cannot prevent extensions of a row (Object.preventExtensions, seal or freeze)");
}

/// <summary>
/// What both row views share: the column names a script may read, the writes it makes to the view (kept
/// beside the row and cleared when the view moves), the keys and property lookups the engine asks of an
/// object, and the refusals of <see cref="RowViewRefusals"/>. A view differs only in where a column's value
/// comes from (<see cref="ReadColumn"/>) and in how it moves to the next row, which ends in
/// <see cref="ResetWrites"/>.
/// </summary>
internal abstract class RowViewObject : ObjectInstance, IRowObjectView
{
    // The rank a name that several columns bear is held under.
    private const int SeveralColumns = -1;

    private readonly string[] _columnNames;
    private readonly Dictionary<string, int> _nameToIndex;
    private readonly bool _hasSameNames;
    private readonly List<JsValue> _cachedKeys;
    private readonly ErrorConstructor _refErrorCtor;
    private readonly ObjectInstance _objectPrototype;
    private Dictionary<string, JsValue>? _overrides;
    private HashSet<JsValue>? _definedKeys;
    private HashSet<string>? _deletedColumns;
    private Dictionary<string, JsValue>? _wideNumbers;

    protected RowViewObject(Engine engine, IReadOnlyList<string> columnNames, int exposedColumnCount, ErrorConstructor refErrorCtor)
        : base(engine)
    {
        _objectPrototype = engine.Intrinsics.Object.PrototypeObject;
        Prototype = _objectPrototype;
        _refErrorCtor = refErrorCtor;
        _columnNames = new string[exposedColumnCount];
        _nameToIndex = new Dictionary<string, int>(exposedColumnCount, StringComparer.Ordinal);
        _cachedKeys = new List<JsValue>(exposedColumnCount);

        for (int i = 0; i < exposedColumnCount; i++)
        {
            var name = columnNames[i];
            _columnNames[i] = name;
            if (!_nameToIndex.TryAdd(name, i)) _nameToIndex[name] = SeveralColumns;
            _cachedKeys.Add(JsString.Create(name));
        }
        _hasSameNames = _nameToIndex.Count < exposedColumnCount;
    }

    public bool HasOverrides => _overrides is { Count: > 0 } || _definedKeys is { Count: > 0 } || _deletedColumns is { Count: > 0 };

    /// <summary>
    /// By column, what the script read in the row the view stands on that a JavaScript number does not hold
    /// (<see cref="JsValueConversion.IsWideNumber"/>): a refused calculation names these columns.
    /// </summary>
    public IReadOnlyDictionary<string, JsValue> WideNumbers => _wideNumbers ??= new Dictionary<string, JsValue>(StringComparer.Ordinal);

    /// <summary>The value of column <paramref name="idx"/> in the row the view stands on.</summary>
    protected abstract JsValue ReadColumn(int idx);

    private JsValue Read(string name, int idx)
    {
        if (idx == SeveralColumns)
            // Not an error of the script, which could catch it and go on.
            throw new InvalidOperationException(StepColumns.Ambiguous(
                $"The script reads column '{name}' of a row", [.. _columnNames.Where(c => c == name)]));

        var value = ReadColumn(idx);
        if (JsValueConversion.IsWideNumber(value))
            (_wideNumbers ??= new Dictionary<string, JsValue>(StringComparer.Ordinal))[_columnNames[idx]] = value;
        return value;
    }

    /// <summary>
    /// Ends the writes of the row the view leaves: they are cleared and the prototype is
    /// <c>Object.prototype</c> again (<see cref="RowViewRefusals"/>).
    /// </summary>
    protected void ResetWrites()
    {
        _overrides?.Clear();
        _deletedColumns?.Clear();
        _wideNumbers?.Clear();
        if (_definedKeys is { Count: > 0 })
        {
            foreach (var key in _definedKeys)
                RemoveOwnProperty(key);
            _definedKeys.Clear();
        }

        Prototype = _objectPrototype;
    }

    public override bool PreventExtensions() => throw RowViewRefusals.PreventExtensions(Engine);

    public override JsValue Get(JsValue property, JsValue receiver)
    {
        if (property.IsString())
        {
            if (_definedKeys is { Count: > 0 } && _definedKeys.Contains(property))
                return base.Get(property, receiver);

            var name = property.AsString();
            if (_overrides != null && _overrides.TryGetValue(name, out var overVal))
                return overVal;

            if ((_deletedColumns is null || !_deletedColumns.Contains(name)) && _nameToIndex.TryGetValue(name, out int idx))
                return Read(name, idx);

            for (var proto = Prototype; proto is not null; proto = proto.Prototype)
            {
                if (proto.GetType().Name == "JsProxy")
                {
                    if (proto.HasProperty(property))
                        return proto.Get(property, receiver);
                    continue;
                }

                var desc = proto.GetOwnProperty(property);
                if (desc != PropertyDescriptor.Undefined)
                {
                    if (desc.IsDataDescriptor())
                        return desc.Value;
                    var getter = desc.Get;
                    return getter is null || getter.IsUndefined()
                        ? JsValue.Undefined
                        : Engine.Call(getter, receiver);
                }
            }

            throw new JavaScriptException(_refErrorCtor, $"Column '{name}' not found in schema");
        }

        return base.Get(property, receiver);
    }

    public override bool Set(JsValue property, JsValue value, JsValue receiver)
    {
        if (property.IsString())
        {
            if (_definedKeys is { Count: > 0 } && _definedKeys.Contains(property))
                return base.Set(property, value, receiver);

            var name = property.AsString();
            _deletedColumns?.Remove(name);
            (_overrides ??= new Dictionary<string, JsValue>(StringComparer.Ordinal))[name] = value;
            return true;
        }

        return base.Set(property, value, receiver);
    }

    /// <summary>
    /// A symbol-keyed write and a property definition land on the base object: the key is remembered so
    /// <see cref="ResetWrites"/> removes it, and the base answers a read of it for the row that wrote it.
    /// </summary>
    public override bool DefineOwnProperty(JsValue property, PropertyDescriptor desc)
    {
        bool alreadyDefined = _definedKeys is { Count: > 0 } && _definedKeys.Contains(property);
        var materialized = PropertyDescriptor.Undefined;
        if (!alreadyDefined)
        {
            materialized = GetOwnProperty(property);
            if (materialized != PropertyDescriptor.Undefined)
                FastSetProperty(property, materialized);
            (_definedKeys ??= []).Add(property);
        }

        if (!base.DefineOwnProperty(property, desc))
        {
            if (!alreadyDefined)
            {
                _definedKeys!.Remove(property);
                if (materialized != PropertyDescriptor.Undefined)
                    RemoveOwnProperty(property);
            }
            return false;
        }

        if (property.IsString())
        {
            var name = property.AsString();
            _overrides?.Remove(name);
            _deletedColumns?.Remove(name);
        }
        return true;
    }

    public override bool Delete(JsValue property)
    {
        if (_definedKeys is { Count: > 0 } && _definedKeys.Contains(property))
        {
            if (!base.Delete(property))
                return false;
            _definedKeys.Remove(property);
            if (property.IsString())
            {
                var name = property.AsString();
                if (_nameToIndex.ContainsKey(name))
                    (_deletedColumns ??= new HashSet<string>(StringComparer.Ordinal)).Add(name);
            }
            return true;
        }

        if (property.IsString())
        {
            var name = property.AsString();
            _overrides?.Remove(name);
            if (_nameToIndex.ContainsKey(name))
                (_deletedColumns ??= new HashSet<string>(StringComparer.Ordinal)).Add(name);
            return true;
        }

        return base.Delete(property);
    }

    public override PropertyDescriptor GetOwnProperty(JsValue property)
    {
        if (_definedKeys is { Count: > 0 } && _definedKeys.Contains(property))
            return base.GetOwnProperty(property);

        if (property.IsString())
        {
            var name = property.AsString();
            if (_overrides != null && _overrides.TryGetValue(name, out var overVal))
                return new PropertyDescriptor(overVal, PropertyFlag.ConfigurableEnumerableWritable);

            if ((_deletedColumns is null || !_deletedColumns.Contains(name)) && _nameToIndex.TryGetValue(name, out int idx))
                return new PropertyDescriptor(Read(name, idx), PropertyFlag.ConfigurableEnumerableWritable);
        }

        return PropertyDescriptor.Undefined;
    }

    public override bool HasProperty(JsValue property)
    {
        if (_definedKeys is { Count: > 0 } && _definedKeys.Contains(property))
            return true;

        if (property.IsString())
        {
            var name = property.AsString();
            if ((_overrides != null && _overrides.ContainsKey(name))
                || ((_deletedColumns is null || !_deletedColumns.Contains(name)) && _nameToIndex.ContainsKey(name)))
                return true;
        }

        return Prototype is { } proto && proto.HasProperty(property);
    }

    public override List<JsValue> GetOwnPropertyKeys(JsTypes types = JsTypes.String | JsTypes.Symbol)
    {
        bool wantString = (types & JsTypes.String) != JsTypes.Empty;
        bool wantSymbol = (types & JsTypes.Symbol) != JsTypes.Empty;

        if (!HasOverrides)
            return wantString ? _cachedKeys : [];

        var keys = new List<JsValue>(
            (wantString ? _cachedKeys.Count + (_overrides?.Count ?? 0) : 0) + (_definedKeys?.Count ?? 0));

        if (wantString)
        {
            for (int i = 0; i < _columnNames.Length; i++)
            {
                if (_deletedColumns is null || !_deletedColumns.Contains(_columnNames[i]))
                    keys.Add(_cachedKeys[i]);
            }

            if (_overrides is { Count: > 0 })
            {
                foreach (var key in _overrides.Keys)
                {
                    if (!_nameToIndex.ContainsKey(key))
                        keys.Add(JsString.Create(key));
                }
            }

            if (_definedKeys is { Count: > 0 })
            {
                foreach (var key in _definedKeys)
                {
                    if (key.IsString() && !_nameToIndex.ContainsKey(key.AsString()))
                        keys.Add(key);
                }
            }
        }

        if (wantSymbol && _definedKeys is { Count: > 0 })
        {
            foreach (var key in _definedKeys)
            {
                if (key.IsSymbol())
                    keys.Add(key);
            }
        }

        return keys;
    }

    public override IEnumerable<KeyValuePair<JsValue, PropertyDescriptor>> GetOwnProperties()
    {
        for (int i = 0; i < _columnNames.Length; i++)
        {
            var name = _columnNames[i];
            if (_deletedColumns is not null && _deletedColumns.Contains(name))
                continue;

            var key = _cachedKeys[i];
            if (_definedKeys is { Count: > 0 } && _definedKeys.Contains(key))
            {
                yield return new KeyValuePair<JsValue, PropertyDescriptor>(key, base.GetOwnProperty(key));
                continue;
            }

            var val = _overrides != null && _overrides.TryGetValue(name, out var overVal)
                ? overVal
                : Read(name, _hasSameNames ? _nameToIndex[name] : i);
            yield return new KeyValuePair<JsValue, PropertyDescriptor>(
                key,
                new PropertyDescriptor(val, PropertyFlag.ConfigurableEnumerableWritable));
        }

        if (_overrides != null)
        {
            foreach (var kvp in _overrides)
            {
                if (!_nameToIndex.ContainsKey(kvp.Key))
                {
                    yield return new KeyValuePair<JsValue, PropertyDescriptor>(
                        JsString.Create(kvp.Key),
                        new PropertyDescriptor(kvp.Value, PropertyFlag.ConfigurableEnumerableWritable));
                }
            }
        }

        if (_definedKeys != null)
        {
            foreach (var key in _definedKeys)
            {
                if (!key.IsString() || !_nameToIndex.ContainsKey(key.AsString()))
                    yield return new KeyValuePair<JsValue, PropertyDescriptor>(key, base.GetOwnProperty(key));
            }
        }
    }
}

/// <summary>
/// Reusable lazy JS object view over a CLR row. Avoids creating a JsObject, copying unused
/// columns, and evaluating a JavaScript Proxy per row while preserving ReferenceError checks.
/// </summary>
internal sealed class JsRowObjectInstance : RowViewObject
{
    private IReadOnlyList<object?> _row = System.Array.Empty<object?>();

    public JsRowObjectInstance(Engine engine, IReadOnlyList<string> columnNames, int exposedColumnCount, ErrorConstructor refErrorCtor)
        : base(engine, columnNames, exposedColumnCount, refErrorCtor)
    {
    }

    /// <summary>
    /// Moves the view to <paramref name="row"/>: the previous row's writes are cleared and its prototype
    /// is <c>Object.prototype</c> again (<see cref="RowViewRefusals"/>).
    /// </summary>
    public void SetRow(IReadOnlyList<object?> row)
    {
        _row = row;
        ResetWrites();
    }

    protected override JsValue ReadColumn(int idx) => JsValueConversion.ClrToJsValue(Engine, _row[idx]);
}

/// <summary>
/// Reusable lazy JS object view backed directly by an Arrow RecordBatch at a mutable row cursor.
/// Column readers are compiled lazily on first property read per column per batch.
/// </summary>
internal sealed class ArrowRowObjectInstance : RowViewObject
{
    private readonly Func<int, JsValue>?[] _readers;
    private RecordBatch? _boundBatch;
    private int _rowIndex;

    public ArrowRowObjectInstance(Engine engine, IReadOnlyList<string> columnNames, int exposedColumnCount, ErrorConstructor refErrorCtor)
        : base(engine, columnNames, exposedColumnCount, refErrorCtor)
    {
        _readers = new Func<int, JsValue>?[exposedColumnCount];
    }

    public void BindBatch(RecordBatch batch)
    {
        if (ReferenceEquals(_boundBatch, batch))
            return;

        _boundBatch = batch;
        System.Array.Clear(_readers);
    }

    /// <summary><see cref="JsRowObjectInstance.SetRow"/> at <paramref name="index"/> of the bound batch.</summary>
    public void SetRowIndex(int index)
    {
        _rowIndex = index;
        ResetWrites();
    }

    protected override JsValue ReadColumn(int idx)
    {
        var reader = _readers[idx] ??= CompileJsReader(
            Engine,
            _boundBatch!.Column(idx),
            _boundBatch.Schema.GetFieldByIndex(idx));
        return reader(_rowIndex);
    }

    /// <summary>
    /// What a script receives of a cell: <see cref="JsValueConversion.ClrToJsValue"/> of what
    /// <see cref="ArrowTypeMap.CompileValueReader"/> reads, its refusals included. A type is named here only to spare the
    /// boxed value of the columns scripts compute on.
    /// </summary>
    internal static Func<int, JsValue> CompileJsReader(Engine engine, IArrowArray array, Field field)
    {
        switch (array)
        {
            case Int32Array a: return i => a.GetValue(i) is { } v ? JsNumber.Create(v) : JsValue.Null;
            case Int64Array a: return i => a.GetValue(i) is { } v ? JsValueConversion.Whole(v) : JsValue.Null;
            case DoubleArray a: return i => a.GetValue(i) is { } v ? JsNumber.Create(v) : JsValue.Null;
            default:
                var read = ArrowTypeMap.CompileValueReader(array, field);
                return i => JsValueConversion.ClrToJsValue(engine, read(i));
        }
    }
}
