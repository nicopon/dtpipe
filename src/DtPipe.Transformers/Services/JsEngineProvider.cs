using Jint;

namespace DtPipe.Transformers.Services;

public class JsEngineProvider : IJsEngineProvider
{
    private readonly ThreadLocal<Engine> _threadLocalEngine;

    public JsEngineProvider()
    {
        _threadLocalEngine = new ThreadLocal<Engine>(CreateEngine, trackAllValues: true);
    }

    public bool EnginePerThread => true;

    public Engine GetEngine()
    {
        return _threadLocalEngine.Value!;
    }

    private Engine CreateEngine()
    {
        // Shared configuration for all JS execution in DtPipe. The engine runs in UTC: a zone-less
        // timestamp enters a script as a Date and leaves it as the same wall clock, whatever the host's
        // zone (under a local zone the value came back shifted by the host's offset).
        var engine = new Engine(cfg =>
        {
            cfg.Strict(true)
                .LimitMemory(256_000_000) // 256MB memory limit for streaming JS pipelines
                .TimeoutInterval(TimeSpan.FromSeconds(5));
            cfg.TimeZone = TimeZoneInfo.Utc;
            cfg.SetWrapObjectHandler(JsTemporalValue.Wrap);
        });

        // An engine serves every script of its thread for as long as the provider lives, so its realm is
        // frozen before the first script: none can leave state there for the next call.
        JsRealmFreeze.Apply(engine);
        return engine;
    }

    public void Dispose()
    {
        // Dispose all created engines
        if (_threadLocalEngine.IsValueCreated)
        {
            foreach (var engine in _threadLocalEngine.Values)
            {
                engine.Dispose();
            }
        }
        _threadLocalEngine.Dispose();
    }
}
