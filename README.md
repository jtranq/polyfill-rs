![polyfill-rs](header.png)

[![Crates.io](https://img.shields.io/crates/v/polyfill-rs.svg)](https://crates.io/crates/polyfill-rs)
[![Documentation](https://docs.rs/polyfill-rs/badge.svg)](https://docs.rs/polyfill-rs)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

A high-performance Polymarket Rust client with latency-optimized data structures and allocator-conscious hot paths. Authenticated trading uses the Polymarket V2 API.

At the time that this project was started, `polymarket-rs-client` was a Polymarket Rust Client with a few GitHub stars, but which seemed to be unmaintained. I took on the task of creating a Rust client which could beat the benchmarks quoted in the README.md of that project, with the added constraint of also maintaining zero alloc hot paths.

I also want to take a moment to clarify what zero-alloc means because I've now recieved double digit messages about this on twitter/x and telegram. In this repository the strict claim is limited to tested, warmed hot paths: existing-level book updates and selected read-side calculations are covered by no-heap-traffic tests that count allocations, reallocations, and deallocations. Snapshot churn, first-seen books, and new price levels can still touch the allocator by design.

Notably order book paths that can touch the allocator by design:
- First time seeing a token/book (HashMap insert + key clone): `src/book.rs`
- New price levels when a sorted side needs to grow: `src/book.rs`
- Book removal/drop paths that release owned buffers: `src/book.rs`


## Live Demo

![Live Polymarket order-book demo](assets/orderbook-demo.gif)

```sh
cargo run --release --locked --example orderbook
```

## Quick Start

Add to your `Cargo.toml`:

```toml
[dependencies]
polyfill-rs = "0.6.0"
```

Replace your imports:

```rust
// Before: use polymarket_rs_client::{ClobClient, Side, OrderType};
use polyfill_rs::{ClobClient, Side, OrderType};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = ClobClient::new("https://clob.polymarket.com");
    let markets = client.get_sampling_markets(None).await?;
    println!("Found {} markets", markets.data.len());
    Ok(())
}
```

## Trading heartbeats

**The first accepted heartbeat enables timeout cancellation for every open order under that API key across markets and processes.** Use one coordinated sender per key. A WebSocket `PING` does not count. See [Polymarket's heartbeat rules](https://docs.polymarket.com/trading/manage-orders#order-heartbeats).

`client.trading_heartbeats()?` creates an idle stream. Poll it continuously with `futures::StreamExt::next` alongside your strategy. The first poll sends a heartbeat. Wait for acceptance before quoting. The stream sends every five seconds and yields the new ID after each acceptance. A mismatched ID gets one retry. A failed send or missed deadline ends the stream with an error. Stop quoting and reconcile open orders and fills before restarting. For manual scheduling use `client.post_heartbeat("")` once and pass each returned ID to the next call.

Cancel and verify open orders before you stop polling. Dropping the stream leaves the deadline active. There is no disarm endpoint. After ten seconds without an accepted heartbeat the exchange can queue a cancellation attempt. Check the outcome because cancellation can be delayed or fail.

## Repeated limit orders

For repeated orders on one token, call `prepare_order_path` once on an authenticated client. It fetches the tick size and negative risk flag. Each call to `create_and_post_prepared_order` then checks the price locally, signs the order and sends only `POST /order`.

```rust
use polyfill_rs::Side;
use rust_decimal::Decimal;

let path = client.prepare_order_path(token_id, None, None, None).await?;
for price in [Decimal::new(45, 2), Decimal::new(46, 2)] {
    client.create_and_post_prepared_order(
        &path, Side::BUY, price, Decimal::from(10), None, None,
    ).await?;
}
```

The path keeps its original settings until you replace it. Call `path.invalidate()` when a `tick_size_change` event matches `path.token_id()`, when the risk setting changes or when you may have missed updates during a disconnect. This disables new orders through all clones. Prepare a new path before resuming. Invalidation does not cancel orders already in progress.

## Performance Comparison

**Real-World API Performance (with network I/O)**

Real-world Polymarket API latency broken down by request phase:

![polyfill-rs benchmark results](assets/benchmark-results.svg)

| Operation | Metric | polyfill-rs | rs-clob-client-v2 | polymarket-rs-client | Official Python Client |
|-----------|--------|-------------|-------------------|----------------------|------------------------|
| **Fetch Markets** | mean ± sd | **321.6 ms ± 92.9 ms** | - | 409.3 ms ± 137.6 ms | 1.366 s ± 0.048 s |
| **Cold Start** | single run | 759.3 ms | **568.0 ms** | - | - |
| **Warm Connection** | single run | **153.0 ms** | 191.9 ms | - | - |
| **Steady Typed Total** | p50 / p95 / p99 | **228.2 / 509.9 / 611.2 ms** | 242.3 / 514.2 / 641.3 ms | - | - |
| **Network-Only Byte Fetch*** | p50 / p95 / p99 | 200.0 / **327.3 / 518.6 ms** | **123.3** / 456.9 / 867.2 ms | - | - |
| **CPU Parse Only** | p50 / p95 / p99 | **0.5 / 1.1 / 1.3 ms** | 1.3 / 1.6 / 1.7 ms | - | - |


**Performance vs polymarket-rs-client:**
- **21.4% faster** 
- **32.5% more consistent** 
- **4.2x faster** than Official Python Client

**Benchmark Methodology:** The `rs-clob-client-v2` comparison separates cold start, warm connection, steady-state typed requests, network-only byte fetches, and CPU-only parsing. The latest local live-network run was on June 22, 2026 against `https://clob.polymarket.com/simplified-markets?next_cursor=MA==`. Steady-state rows use 40 paired iterations with alternating order and 100ms delay after 5 warmups; parse rows use 300 iterations from a cached 480KB payload. The network-only row is a selected raw HTTP diagnostic, not a typed SDK method result: it compares polyfill's actual HTTP client with a reqwest client using the `rs-clob-client-v2` default headers and no typed deserialization. The benchmark now prints a full network-only transport matrix covering default reqwest, `rs-clob-client-v2` headers, polyfill's actual client, and polyfill-tuned header variants. The CPU parse row compares polyfill's SIMD-backed typed parser against the `rs-clob-client-v2` request-helper parse path; direct serde parsing of the SDK response type measured 0.5 / 0.6 / 0.6 ms. Run it with `cargo run --release --example official_client_side_by_side_benchmark --features official-client-benchmark`. See `examples/side_by_side_benchmark.rs` in commit `a63a170`: https://github.com/floor-licker/polyfill-rs/blob/a63a170/examples/side_by_side_benchmark.rs for the original legacy benchmark implementation.

**Computational Performance (pure CPU, no I/O)**

| Operation | Performance | Notes |
|-----------|-------------|-------|
| **Order Book Updates (1000 ops)** | 69.6 µs | ~14.4M updates/sec, no allocator traffic for warmed existing-level paths |
| **Spread/Mid Calculations** | 26.6 ns | best bid/ask + spread + mid over sorted-vector book sides |
| **JSON Parsing (480KB)** | ~0.5 ms | SIMD-backed parsing for large REST market responses and benchmarked polyfill typed parse path |
| **WS `book` hot path (decode + apply)** | ~0.24 µs / 1.56 µs / 5.92 µs | 1 / 16 / 64 levels-per-side, strict fixed-point tape parser with generation-marked snapshot retention (see `benches/ws_hot_path.rs`) |

Run the WS hot-path benchmark locally with `cargo bench --bench ws_hot_path`.

**Parsing paths**

`WsBookUpdateProcessor` in `src/ws_hot_path.rs` reads `book` and `price_change` events from a reusable `simd-json` tape and applies them directly to the book. The general stream parser in `src/decode.rs` uses `serde_json::Value` to handle mixed batches and unknown event types. It can allocate when decoding messages and converting numeric fields.

**WebSocket book ordering**

Two snapshots can share a millisecond timestamp and an empty `hash` even when the best bid has changed. `WebSocketBookApplier` tracks [Polymarket’s `epoch` and `seq`](https://docs.polymarket.com/market-data/realtime-data#keep-a-local-order-book-in-sync) separately for each outcome. A `book` snapshot includes all changes through its `seq`. The applier skips older snapshots and changes already covered by the book. If the initial snapshot has no sequence, tracking starts with the first numbered change. A gap before that change cannot be detected.

Keep polling the stream. If a change skips a number, loses its sequence or starts a new epoch, the applier clears that outcome and resubscribes for a fresh snapshot. Custom transports using `WsBookUpdateProcessor` must resubscribe for each ID in `WsBookApplyStats::resync_assets`. Read `OrderBook::ws_cursor` for the current position. The existing `sequence` field still tracks legacy deltas.

Book sizes retain six decimal places. Use the `Decimal` views such as `best_bid()` for full precision. The `FastBookLevel` views still use four decimal places and truncate smaller fractions.

**Key Performance Optimizations:**

The 21.4% performance improvement comes from HTTP/2 tuning with 512KB stream windows optimized for 469KB payloads, explicit Polymarket request headers, SIMD-backed parsing where the client uses the typed fast-response helper for large REST market responses, and opt-in connection prewarming/keep-alive support.

### Memory Architecture

Books retain all received levels so incremental updates keep the correct best prices. The configured `max_depth` limits returned views. Storage grows with the number of live levels. Hot data structures group frequently-accessed fields for cache line efficiency. Allocation-sensitive hot paths are covered by targeted no-heap-traffic tests where the implementation currently avoids allocation, reallocation, and deallocation.

### Architectural Principles

Price data converts to fixed-point at ingress boundaries while maintaining tick-aligned precision. The critical path uses integer arithmetic with branchless operations. Data converts back to IEEE 754 at egress for API compatibility. This enables deterministic execution with predictable instruction counts.

### Measured Network Improvements

| Optimization Technique | Performance Gain | Use Case |
|------------------------|------------------|----------|
| **Optimized HTTP client** | **11% baseline improvement** | Every API call |
| **Connection pre-warming** | **70% faster subsequent requests** | Application startup |
| **Request parallelization** | **200% faster batch operations** | Multi-market data fetching |
| **Circuit breaker resilience** | **Better uptime during instability** | Production trading systems |

## License

Licensed under either the [Apache License, Version 2.0](LICENSE-APACHE) or the
[MIT license](LICENSE-MIT), at your option.
