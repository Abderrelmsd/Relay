using System.Collections.Concurrent;
using Microsoft.Extensions.Options;

namespace Relay;

/// <summary>
/// What one pass needs to know about the circuits. <see cref="Blocked"/> are destinations that must not be claimed now (open, or a probe is in flight);
/// <see cref="Tripped"/> are all destinations with any breaker state, meaning an open circuit (blocked, or ready for a probe) or a closed one that has seen consecutive failures. Anything else is clean and needs no store call.
/// </summary>
public sealed record BreakerSnapshot(IReadOnlySet<string> Blocked, IReadOnlySet<string> Tripped)
{
    public static BreakerSnapshot Empty { get; } = new(new HashSet<string>(), new HashSet<string>());
}

/// <summary>
/// Where circuit-breaker state lives. The in-memory default keeps it per process; a shared store (see <see cref="PostgresBreakerStore"/>) makes every
/// instance see the same failure count, open time and probe slot, so a failing destination opens after one threshold cluster-wide and gets one probe per
/// break period however many instances run. Thresholds and durations come from <see cref="RelayOptions"/>.
/// </summary>
public interface IBreakerStore
{
    /// <summary>The destinations that are blocked or tripped at <paramref name="now"/>.</summary>
    Task<BreakerSnapshot> SnapshotAsync(DateTimeOffset now, CancellationToken ct);

    /// <summary>
    /// True if a delivery to <paramref name="destination"/> may proceed. A closed circuit always admits. After the break, exactly one caller at a time is
    /// admitted as the probe, and its slot expires after <see cref="RelayOptions.LeaseDuration"/> so a probe that never reports back (a crashed instance) is replaced.
    /// </summary>
    Task<bool> TryAcquireAsync(string destination, DateTimeOffset now, CancellationToken ct);

    /// <summary>The destination answered: the circuit closes and the failure count resets.</summary>
    Task RecordSuccessAsync(string destination, CancellationToken ct);

    /// <summary>A transient failure. At the threshold (or for a circuit that is already open) the circuit opens at <paramref name="now"/>, and any probe slot is released.</summary>
    Task RecordFailureAsync(string destination, DateTimeOffset now, CancellationToken ct);
}

/// <summary>Per-process breaker state. The default.</summary>
public sealed class InMemoryBreakerStore(IOptions<RelayOptions> options) : IBreakerStore
{
    private sealed class State { public int Failures; public DateTimeOffset? OpenedAt; public DateTimeOffset? ProbeUntil; }
    private readonly ConcurrentDictionary<string, State> _states = new();
    private readonly RelayOptions _o = options.Value;

    public Task<BreakerSnapshot> SnapshotAsync(DateTimeOffset now, CancellationToken ct)
    {
        if (_o.CircuitFailureThreshold <= 0) return Task.FromResult(BreakerSnapshot.Empty);
        var blocked = new HashSet<string>();
        var tripped = new HashSet<string>();
        foreach (var (key, s) in _states)
            lock (s)
            {
                if (s.OpenedAt is not { } opened)
                {
                    if (s.Failures > 0) tripped.Add(key);
                    continue;
                }
                tripped.Add(key);
                if (now < opened + _o.CircuitBreakDuration || s.ProbeUntil > now) blocked.Add(key);
            }
        return Task.FromResult(new BreakerSnapshot(blocked, tripped));
    }

    public Task<bool> TryAcquireAsync(string destination, DateTimeOffset now, CancellationToken ct)
    {
        if (_o.CircuitFailureThreshold <= 0) return Task.FromResult(true);
        var s = _states.GetOrAdd(destination, _ => new State());
        lock (s)
        {
            if (s.OpenedAt is not { } opened) return Task.FromResult(true);
            if (now < opened + _o.CircuitBreakDuration || s.ProbeUntil > now) return Task.FromResult(false);
            s.ProbeUntil = now + _o.LeaseDuration;
            return Task.FromResult(true);
        }
    }

    public Task RecordSuccessAsync(string destination, CancellationToken ct)
    {
        if (_states.TryGetValue(destination, out var s))
            lock (s) { s.Failures = 0; s.OpenedAt = null; s.ProbeUntil = null; }
        return Task.CompletedTask;
    }

    public Task RecordFailureAsync(string destination, DateTimeOffset now, CancellationToken ct)
    {
        if (_o.CircuitFailureThreshold <= 0) return Task.CompletedTask;
        var s = _states.GetOrAdd(destination, _ => new State());
        lock (s)
        {
            s.ProbeUntil = null;
            if (s.OpenedAt is not null || ++s.Failures >= _o.CircuitFailureThreshold) s.OpenedAt = now;
        }
        return Task.CompletedTask;
    }
}

/// <summary>The processor's view of the breakers: one snapshot per pass, then a store call only for destinations that are not fully closed.</summary>
internal sealed class DestinationBreakers(IBreakerStore store, TimeProvider time)
{
    public Task<BreakerSnapshot> SnapshotAsync(CancellationToken ct) => store.SnapshotAsync(time.GetUtcNow(), ct);

    public Task<bool> TryAcquireAsync(string destination, CancellationToken ct) => store.TryAcquireAsync(destination, time.GetUtcNow(), ct);

    public Task SuccessAsync(string destination, CancellationToken ct) => store.RecordSuccessAsync(destination, ct);

    public Task FailureAsync(string destination, CancellationToken ct) => store.RecordFailureAsync(destination, time.GetUtcNow(), ct);
}
