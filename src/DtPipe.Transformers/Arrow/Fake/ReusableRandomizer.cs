using Apache.Arrow;
using Bogus;

namespace DtPipe.Transformers.Arrow.Fake;

internal sealed class FastSeedableRandom : System.Random
{
    private SplitMix64 _rng = new(1UL);

    public FastSeedableRandom() : base(0) { }

    public void Restart(SplitMix64 random) => _rng = random;

    protected override double Sample() => _rng.NextDouble();
    public override int Next() => (int)(_rng.NextUInt64() & 0x7FFFFFFFUL);
    public override int Next(int maxValue) => maxValue <= 0 ? 0 : _rng.NextInt(maxValue);
    public override int Next(int minValue, int maxValue) => _rng.NextInt(minValue, maxValue);
    public override long NextInt64() => (long)(_rng.NextUInt64() & 0x7FFFFFFFFFFFFFFFUL);
    public override long NextInt64(long maxValue) => maxValue <= 0 ? 0 : _rng.NextInt64(maxValue);
    public override long NextInt64(long minValue, long maxValue) => minValue >= maxValue ? minValue : _rng.NextInt64(minValue, maxValue);
    public override double NextDouble() => _rng.NextDouble();
    public override void NextBytes(byte[] buffer) => _rng.NextBytes(buffer);
    public override void NextBytes(Span<byte> buffer) => _rng.NextBytes(buffer);
}

internal sealed class ReusableRandomizer : Randomizer
{
    private readonly FastSeedableRandom _fastRandom = new();

    public ReusableRandomizer() : base(0)
    {
        localSeed = _fastRandom;
    }

    public void Restart(SplitMix64 random) => _fastRandom.Restart(random);
}

/// <summary>
/// A column of values Bogus makes. Each generator has a <see cref="Faker"/> of its own, so that columns are made in parallel,
/// whose randomness restarts at every row from the row's seed.
/// </summary>
internal sealed class BogusFallbackGenerator : IFakeColumnGenerator
{
    private readonly ReusableRandomizer _randomizer = new();
    private readonly Faker _faker;
    private readonly Func<Faker, object?> _generator;

    public BogusFallbackGenerator(string locale, Func<Faker, object?> generator)
    {
        _faker = new Faker(locale) { Random = _randomizer };
        _generator = generator;
    }

    public IArrowArray GenerateColumn(Field targetField, FakeRows rows) => rows.Values(targetField, random =>
    {
        _randomizer.Restart(random);
        return _generator(_faker);
    });
}
