# Persistent mode (长连实时) — design notes

> `TdxPersistentClient` (`src/persistent.rs`, v0.4.0). The "long-lived
> connection" half of the two-mode design finalized 2026-11-03; the
> short-connection half is `TdxClientFactory` (`src/factory.rs`).

## What "realtime" means here

TDX HQ servers have **no server-side push** — every implementation that
looks realtime is polling. injoyai/tdx keeps one connection alive with a
30s `0x0004` heartbeat and multiplexes requests by MsgID; pytdx opens a
fresh connection per API call. Our persistent mode is the middle ground:
**one long connection reused across requests + idle heartbeat +
high-frequency polling** (target 3s ticks vs the 60s snapshot refresher).

## 长连 vs 短连 — when to use which

| Dimension | `TdxPersistentClient` (长连) | `TdxClientFactory` (短连) |
|---|---|---|
| Connection per request | 0 (reused) | 1 (`connect_fresh`) |
| Handshake cost | once per session (~tens of ms) | once per call |
| Request latency | RTT only (~30-80ms) | RTT + TCP + handshake |
| Server load (3s polling) | 1 connection, 0.33 req/s idle-safe | 1 handshake / 3s (server may throttle) |
| Blast radius of a stuck call | holds the client mutex through one bounded episode | strands only its own socket |
| Concurrency model | strictly serial on the one connection (mutex) | fully parallel callers |
| Failure recovery | episode (backoff) → degrade → promote (self-heal) | next call just connects again |
| Best for | intraday quasi-realtime watch (quotes/call-auction/minute), snapshot refresher in persistent mode | batch backfill, sector files, one-shot report downloads, anything parallel |

Rule of thumb: **interactive polling → persistent; batch/parallel →
factory.** The persistent layer's connection acquisition IS the factory
(`FactoryConnectProvider` wraps `connect_fresh`), so both modes share the
10-min health-probe cache and the 30-min factory blacklist — no second
governance stack.

## Lifecycle (the state machine)

```
            request fails                       episode exhausted
 Connected ───────────────► Down ──episode──────────► Degraded
     ▲                        │   (≤ N establishes,      │  cooldown (60s):
     │     establish ok        │    exp backoff)         │  per-use one-shots only
     └─────────────────────────┘                         │
     ▲        install + retry                            │ one-shot succeeds
     └───────────────────────────────────────────────────┘  (promoted = self-heal)
```

- **Fast path**: request runs on the live connection (client mutex held
  only for the request itself).
- **Episode**: serialized (`episode` mutex; the client mutex is NOT held
  during backoff sleeps). Each successful establish is installed as the
  new long connection and the failed request retried on it.
- **Degrade (降级不断服)**: after an exhausted episode the client serves
  every request through a per-use factory connection for `degrade_cooldown`
  — service continues even while long mode is abandoned. The first
  successful one-shot is **promoted** back to long mode, mirroring the
  "TDX 恢复自动回归主源" failover-chain principle from the liang PRD.
- Defaults: heartbeat 30s, 2 episode attempts, 500ms→8s backoff, 60s
  cooldown. Worst-case stall of one `execute` during a total outage is
  bounded (~episode duration + one `connect_fresh`), on par with the
  existing `TdxClient::send_and_recv_retry` worst case.

## Heartbeat

A background thread wakes at `min(heartbeat_interval, 1s)` granularity
holding a `Weak<Inner>` (dropping all clones stops it). It fires a
`get_security_count` keepalive (18-byte request, 2-byte reply) only when
the link is **up AND idle** for `heartbeat_interval`. A 3s watch loop
never idles 30s, so in practice the heartbeat only covers gaps between
watch sessions / quiet snapshots. Heartbeat failure marks the link down —
reconnection stays owned by the next `execute` (the heartbeat never runs
an episode).

## Why no MsgID multiplexing (decision kept)

injoyai multiplexes concurrent requests over one connection with an
atomic MsgID counter + async wait table. Our load is a serial 3s poller
and a 30s snapshot refresher — synchronous request/response over a mutex
is simpler and adequate. Recorded in `docs/injoyai-comparison.md` §5;
revisit only if a future consumer genuinely needs concurrent in-flight
requests on one connection.

## API surface

```rust,ignore
let client = TdxPersistentClient::new(factory);   // or with_config / with_connect_provider
client.connect()?;                                 // handshake once + heartbeat thread

// Every TdxClient fetch_* is reachable through execute (closure, not 25
// forwarding stubs — a Deref would bypass the reconnect logic):
let count = client.execute(|c| c.fetch_security_count(Market::SZ))?;

// High-frequency polling (default target 3s), callback on the watcher thread:
let handle = client.watch_quotes(
    &[(Market::SH, "600519"), (Market::SZ, "000001")],
    Duration::from_secs(3),
    |quotes: &[Quote]| { /* ... */ },
);
handle.stop(); // or just drop it

client.stats();   // requests / handshakes / reconnects / degraded_fallbacks / heartbeats
client.state();   // Connected | Down | Degraded
```

`stats().handshakes == 1` across a session is the connection-reuse
invariant (asserted by `examples/persistent_smoke.rs`).

## Testing strategy

The full state machine is covered **without any network**: a fake
in-process TDX server (`127.0.0.1:0`) speaks just enough protocol —
2-packet handshake (16B zero headers), 18-byte security-count requests,
scriptable connection kills — plus a `ScriptedProvider` that can fail
individual `establish` calls. This exercises: single-connection reuse,
failure→episode→reconnect, episode exhaustion→degrade→promote
(self-heal), cooldown skipping, total-outage error path, idle-heartbeat
firing, and watcher tick/stop/Weak-exit behavior. The live smoke
(`cargo run --example persistent_smoke`) validates against real servers:
60s × 3s watch on 600519/000001, asserts 20 ticks and `handshakes == 1`
(price movement visible only during trading hours; after close the
assertions degrade to polling stability + reuse, which is what CI-less
environments can guarantee).

## liang integration (v0.4.0 wiring)

`liang-api`'s market-snapshot refresher reads `[tdx]
persistent_mode = true` (default `false`, env
`LIANG_TDX_PERSISTENT_MODE`) and then sources its core-index quotes
through one process-wide `TdxPersistentClient` instead of a per-cycle
`connect_fresh`. With the flag off, behavior is byte-identical to
before. See `liang-server/crates/liang-api/src/market_data_snapshot.rs`.
