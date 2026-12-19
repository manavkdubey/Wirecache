# WireCache

[![CI](https://github.com/manavkdubey/Wirecache/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/manavkdubey/Wirecache/actions/workflows/ci.yml)

A caching reverse proxy for a single HTTP/1.1 origin, written in Rust with Tokio and Hyper.

When many clients ask for the same uncached URL at the same time, WireCache sends one request to the origin and gives everyone the result. In the stampede test, 100 concurrent misses turn into **1 origin fetch**.

It's a focused systems project, not a production CDN or a full RFC 9111 cache.

## Quick start

Needs stable Rust and Python 3 on Linux.

```sh
./scripts/demo_stampede.sh
```

The demo sends 100 requests straight through, then a burst of 100 concurrent requests through the cache. The origin should see 100 requests the first time and 1 the second. The script starts its own local services and cleans up after itself. A manual two-terminal version is in [docs/DEMO.md](docs/DEMO.md).

With your own origin:

```sh
cargo run --release -- --upstream http://127.0.0.1:9000 --cache-path-prefix /public/
curl -s -D - -o /dev/null -H 'User-Agent:' http://127.0.0.1:8080/public/data
curl http://127.0.0.1:8080/metrics
```

Only paths under `--cache-path-prefix` are cached, and only when the origin marks the response public and fresh. Without a prefix, caching is off. The curl example drops the `User-Agent` header because requests with extra headers skip the cache. `/healthz` and `/metrics` are answered by the proxy itself. `cargo run -- --help` lists every limit.

## How it works

```mermaid
flowchart TD
    C[HTTP/1.1 clients] --> P{Public fixed-profile GET?}
    P -- no --> B[Private streaming through pooled client]
    P -- yes --> H{Fresh cache entry?}
    H -- yes --> R[Independent response]
    H -- no --> F[Bounded flight admission and cache recheck]
    F --> O[Coordinator-owned origin fetch]
    O --> V{Safe complete fresh body?}
    V -- yes --> S[Cache and retained shared snapshot]
    S --> R
    V -- no --> L[Private response to original caller]
    V -- no --> Q[Followers fetch independently]
    Q --> B
    L --> R
    B --> R
```

- **What gets cached:** plain GETs on public paths, with no auth, cookies, ranges, conditional headers or extra headers. The response has to be a complete 200 under the size limit, with explicit shared freshness and no `Vary`, cookies, `private`/`no-store`/`no-cache` or content encoding.
- **Freshness:** worked out from `Date` and `Age`, plus the time spent buffering and sitting in the cache.
- **Single-flight:** the first miss starts an origin fetch that runs on its own, so it finishes even if that client disconnects. Other callers wait for it, each with a deadline. If the response can't be shared, the first caller gets it privately and the rest fetch on their own.
- **Invalidation:** a write to a URL drops its cache entry. A fetch that started before the write can't put old data back.
- **Revalidation:** an expired entry with an `ETag` or `Last-Modified` gets one shared conditional request, and a `304` refreshes it. See [ADR-007](docs/adr/ADR-007-etag-revalidation.md).
- **Everything is bounded:** cache size, entries, connections, origin calls, in-flight fetches, waiters and timeouts all have caps. When it's overloaded it answers `503` with `Retry-After`.

Defaults: 64 MiB and 4096 entries of cache, 1 MiB max cacheable body, 128 connections, 64 concurrent origin calls, 128 waiters per URL and 1024 in total, a 3 s origin timeout, a 5 s wait timeout and a 10 s idle timeout. Ctrl-C cancels in-flight work and gives open connections up to 5 s to finish.

## Benchmarks

Ryzen 7 4800H, Linux, 2 Tokio workers per process, 4 KiB responses, 200 ms origin delay. Each number is the median of 3 runs. None of the 12 runs had errors.

| Mode | Requests / concurrency per run | p99 ms | Requests/s | Origin fetches | Proxy peak RSS MiB |
|---|---:|---:|---:|---:|---:|
| Direct origin | 600 / 32 | 202.71 | 156.53 | 600 | — |
| Pass-through | 600 / 32 | 203.44 | 156.09 | 600 | 6.75 |
| Warm cache | 100,000 / 32 | 0.78 | 72,339.41 | 0 | 6.04 |
| Cold burst | 100 / 100 | 203.68 | 490.06 | 1 | 7.02 |

The cold burst is one batch of 100, so its requests/s isn't sustained throughput. These ran on a normal desktop with a small working set. Methodology, p50/p95 and CPU numbers are in [docs/BENCHMARKS.md](docs/BENCHMARKS.md), and the raw data is in [bench/reference/2026-10-31/](bench/reference/2026-10-31/).

To run them yourself:

```sh
./scripts/bench.sh
```

Results are written to `bench/results/`, which is gitignored.

## Tests

```sh
cargo fetch --locked
cargo fmt --check
cargo clippy --offline --locked --all-targets -- -D warnings
cargo test --offline --locked
python3 -m unittest discover -s scripts/tests
```

There are 79 Rust tests and 7 Python tests. They cover concurrent coalescing, client disconnects and panics, keeping private responses private, body framing, races between writes and cache fills, slow clients and overload. CI runs all of them plus the demo.

## Not supported

TLS, HTTP/2 and HTTP/3, tunnels and upgrades, more than one origin, disk or distributed caching, and `Vary`-based variants. The proxy only sees changes that go through it.

## Docs

- [Threat model](docs/THREAT_MODEL.md), [resource limits](docs/RESOURCE_LIMITS.md), [metrics](docs/METRICS.md), [demo](docs/DEMO.md), [benchmarks](docs/BENCHMARKS.md)
- Design decisions: [fixed origin](docs/adr/ADR-001-fixed-origin.md), [cache policy](docs/adr/ADR-002-cache-policy.md), [body buffering](docs/adr/ADR-003-body-buffering.md), [flight lifecycle](docs/adr/ADR-004-flight-lifecycle.md), [publication ordering](docs/adr/ADR-005-flight-publication.md), [LRU and invalidation](docs/adr/ADR-006-cache-storage.md), [revalidation](docs/adr/ADR-007-etag-revalidation.md)
