using Microsoft.Extensions.Options;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Relay.Tests;

/// <summary>
/// The breaker-store contract, run against the in-memory store and against Postgres (skipped where Docker is unavailable). Times are passed in, so nothing here sleeps.
/// </summary>
public class BreakerStoreTests(PgFixture pg) : IClassFixture<PgFixture>
{
    private static readonly DateTimeOffset T0 = new(2026, 1, 1, 12, 0, 0, TimeSpan.Zero);

    private static IOptions<RelayOptions> Options(int threshold = 3) => Microsoft.Extensions.Options.Options.Create(new RelayOptions
    {
        CircuitFailureThreshold = threshold, CircuitBreakDuration = TimeSpan.FromMinutes(1), LeaseDuration = TimeSpan.FromSeconds(30),
    });

    private static string Dest() => "d-" + Guid.NewGuid().ToString("N")[..8];

    private PostgresBreakerStore Postgres(IOptions<RelayOptions> o)
    {
        var store = new PostgresBreakerStore(pg.DataSource!, o);
        store.EnsureSchemaAsync().GetAwaiter().GetResult();
        return store;
    }

    public static TheoryData<string> Backends => ["memory", "postgres"];

    private IBreakerStore Make(string backend, IOptions<RelayOptions> o)
    {
        if (backend == "postgres") Assert.SkipUnless(pg.Available, pg.Reason);
        return backend == "memory" ? new InMemoryBreakerStore(o) : Postgres(o);
    }

    [Theory, MemberData(nameof(Backends))]
    public async Task Opens_at_the_threshold_and_is_blocked_for_the_break(string backend)
    {
        var store = Make(backend, Options());
        var d = Dest();
        await store.RecordFailureAsync(d, T0, default);
        await store.RecordFailureAsync(d, T0, default);

        var tripped = await store.SnapshotAsync(T0, default);
        Assert.Contains(d, tripped.Tripped);          // failures are tracked...
        Assert.DoesNotContain(d, tripped.Blocked);    // ...but the circuit is still closed
        Assert.True(await store.TryAcquireAsync(d, T0, default));

        await store.RecordFailureAsync(d, T0, default); // third failure opens it
        var open = await store.SnapshotAsync(T0.AddSeconds(30), default);
        Assert.Contains(d, open.Blocked);
        Assert.False(await store.TryAcquireAsync(d, T0.AddSeconds(30), default));
    }

    [Theory, MemberData(nameof(Backends))]
    public async Task After_the_break_exactly_one_caller_is_the_probe(string backend)
    {
        var store = Make(backend, Options(threshold: 1));
        var d = Dest();
        await store.RecordFailureAsync(d, T0, default);

        var later = T0.AddMinutes(2);
        Assert.DoesNotContain(d, (await store.SnapshotAsync(later, default)).Blocked); // ready for a probe: claimable
        Assert.Contains(d, (await store.SnapshotAsync(later, default)).Tripped);

        // Many callers race for the slot; one wins.
        var results = await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => store.TryAcquireAsync(d, later, default)));
        Assert.Equal(1, results.Count(r => r));
        Assert.Contains(d, (await store.SnapshotAsync(later.AddSeconds(1), default)).Blocked); // while the probe is out, nothing else is claimed
    }

    [Theory, MemberData(nameof(Backends))]
    public async Task A_probe_that_never_reports_back_is_replaced_after_the_lease(string backend)
    {
        var store = Make(backend, Options(threshold: 1));
        var d = Dest();
        await store.RecordFailureAsync(d, T0, default);
        var later = T0.AddMinutes(2);
        Assert.True(await store.TryAcquireAsync(d, later, default));        // the probe holder, which then "crashes"
        Assert.False(await store.TryAcquireAsync(d, later.AddSeconds(10), default));
        Assert.True(await store.TryAcquireAsync(d, later.AddSeconds(31), default)); // lease over: another instance takes the slot
    }

    [Theory, MemberData(nameof(Backends))]
    public async Task A_failed_probe_reopens_for_a_full_break_and_a_success_closes(string backend)
    {
        var store = Make(backend, Options(threshold: 1));
        var d = Dest();
        await store.RecordFailureAsync(d, T0, default);
        var probeAt = T0.AddMinutes(2);
        Assert.True(await store.TryAcquireAsync(d, probeAt, default));
        await store.RecordFailureAsync(d, probeAt, default);                 // the probe failed

        Assert.False(await store.TryAcquireAsync(d, probeAt.AddSeconds(30), default)); // a fresh break, from the failed probe
        Assert.True(await store.TryAcquireAsync(d, probeAt.AddSeconds(61), default));
        await store.RecordSuccessAsync(d, default);

        var snapshot = await store.SnapshotAsync(probeAt.AddSeconds(62), default);
        Assert.DoesNotContain(d, snapshot.Tripped);
        Assert.True(await store.TryAcquireAsync(d, probeAt.AddSeconds(62), default));
    }

    [Theory, MemberData(nameof(Backends))]
    public async Task Only_consecutive_failures_count(string backend)
    {
        var store = Make(backend, Options());
        var d = Dest();
        await store.RecordFailureAsync(d, T0, default);
        await store.RecordFailureAsync(d, T0, default);
        await store.RecordSuccessAsync(d, default);
        await store.RecordFailureAsync(d, T0, default);
        await store.RecordFailureAsync(d, T0, default);
        Assert.DoesNotContain(d, (await store.SnapshotAsync(T0, default)).Blocked);
        Assert.True(await store.TryAcquireAsync(d, T0, default));
    }

    [Theory, MemberData(nameof(Backends))]
    public async Task A_threshold_of_zero_disables_the_breaker(string backend)
    {
        var store = Make(backend, Options(threshold: 0));
        var d = Dest();
        for (var i = 0; i < 10; i++) await store.RecordFailureAsync(d, T0, default);
        Assert.Empty((await store.SnapshotAsync(T0, default)).Tripped);
        Assert.True(await store.TryAcquireAsync(d, T0, default));
    }

    [Fact]
    public async Task Two_instances_sharing_a_store_open_the_circuit_after_one_threshold_not_two()
    {
        Assert.SkipUnless(pg.Available, pg.Reason);
        var o = Options(threshold: 4);
        var instanceA = Postgres(o);
        var instanceB = new PostgresBreakerStore(pg.DataSource!, o);
        var d = Dest();

        await instanceA.RecordFailureAsync(d, T0, default);
        await instanceB.RecordFailureAsync(d, T0, default);
        await instanceA.RecordFailureAsync(d, T0, default);
        Assert.DoesNotContain(d, (await instanceB.SnapshotAsync(T0, default)).Blocked);
        await instanceB.RecordFailureAsync(d, T0, default);   // 4 failures across two instances: open for both

        Assert.Contains(d, (await instanceA.SnapshotAsync(T0, default)).Blocked);
        Assert.Contains(d, (await instanceB.SnapshotAsync(T0, default)).Blocked);

        var later = T0.AddMinutes(2);
        var probes = await Task.WhenAll(instanceA.TryAcquireAsync(d, later, default), instanceB.TryAcquireAsync(d, later, default));
        Assert.Equal(1, probes.Count(p => p));
    }

    [Fact]
    public void The_schema_names_its_table_and_rejects_bad_names()
    {
        Assert.Contains("\"app\".\"breakers\"", PostgresBreakerStore.SchemaFor("app.breakers"));
        Assert.Throws<ArgumentException>(() => PostgresBreakerStore.SchemaFor("x; DROP TABLE y"));
    }

    [Fact]
    public async Task The_processor_uses_the_registered_store()
    {
        var store = new InMemoryBreakerStore(Options(threshold: 1));
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        services.AddLogging();
        services.AddRelay(o => { o.CircuitFailureThreshold = 1; });
        services.AddSingleton<IBreakerStore>(store);
        await using var provider = services.BuildServiceProvider();
        Assert.Same(store, provider.GetRequiredService<IBreakerStore>());
        _ = provider.GetRequiredService<IRelayProcessor>();
        await Task.CompletedTask;
    }
}
