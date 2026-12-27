![polyfill-rs](header.png)

[![Crates.io](https://img.shields.io/crates/v/polyfill-rs.svg)](https://crates.io/crates/polyfill-rs)
[![Documentation](https://docs.rs/polyfill-rs/badge.svg)](https://docs.rs/polyfill-rs)
[![License](https://img.shields.io/badge/license-MIT%2FApache--2.0-blue.svg)](#license)

A high-performance Polymarket Rust client with latency-optimized data structures and allocator-conscious hot paths. Orders support Exchange V2 tokens and Exchange V3 positions.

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

If you're moving from Polymarket's official Rust SDK, see the [migration guide](docs/MIGRATION.md).

Add to your `Cargo.toml`:

```toml
[dependencies]
polyfill-rs = "0.8.0"
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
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

## Choosing the exchange

`client.for_exchange(market.exchange()?)` returns a client that uses Exchange V2 tokens for `v1` markets and Exchange V3 positions for `v2` markets. For [V3 allowances](https://docs.polymarket.com/migrate/polymarket-v2/api-integrations), use `AssetType::CONDITIONAL_V2` and pass the position ID in `token_id`.

## Trading heartbeats

**After the first accepted heartbeat, a [10-second lapse](https://docs.polymarket.com/trading/manage-orders#order-heartbeats) can trigger cancellation of every open order under that API key.**

Continuously poll one `client.trading_heartbeats()?` stream per key. Wait for the first accepted heartbeat before quoting. If the stream fails, stop quoting and check orders and fills. Before you stop polling, cancel open orders and confirm they’re closed.

## Native order signing

With a C toolchain installed, enable the `native-signing` Cargo feature to switch from the default Rust `k256` signer to `libsecp256k1`.

## Repeated limit orders

The client caches tick size and negative risk for one second by default. Reuse a prepared path to validate and sign locally so each order needs only `POST /order`.

```rust
let path = client.prepare_order_path(token_id, None, None, None).await?;
for price in prices {
    client.create_and_post_prepared_order(&path, Side::BUY, price, size, None, None).await?;
}
```

Prepared paths outlive the one-second cache. Call `with_order_metadata(&client)` on your market stream before subscribing and prepare a new path after a tick change or disconnect.

## Market orders from a local book

Connect your WebSocket feed with `with_order_metadata(&client)` and wait for a sequenced book. Keep your clock synchronized because the age limit uses the exchange timestamp.

```rust
let path = client.prepare_market_order_path(token_id).await?;
let max_age = std::time::Duration::from_millis(250);
let signed = client.create_market_order_from_book(&path, &books, &args, max_age).await?;
```

The client rejects stale, crossed or unsequenced books without fetching a REST snapshot. Prepare again after a tick change, sequence gap or disconnect.

## Batch orders

Submit up to 15 signed orders with `client.post_orders(orders).await?` and check each result’s `success` flag. If the response is missing or incomplete, check open orders and fills before resubmitting.

## Performance Comparison

**Real-World API Performance (with network I/O)**

Real-world Polymarket API latency broken down by request phase:

![polyfill-rs benchmark results](assets/benchmark-results.svg)

| Operation | Metric | polyfill-rs | rs-clob-client-v2 | polymarket-rs-client | Official Python Client |
|-----------|--------|-------------|-------------------|----------------------|------------------------|
| **Fetch Markets (legacy)** | mean ± sd | **321.6 ms ± 92.9 ms** | - | 409.3 ms ± 137.6 ms | 1.366 s ± 0.048 s |
| **Cold Start** | p50 | 1341.0 ms | **1301.6 ms** | - | - |
| **Warm Connection** | p50 | **109.5 ms** | 507.7 ms | - | - |
| **Steady Typed Total** | p50 / p95 / p99 | **99.0 / 1105.6 / 1457.3 ms** | 542.7 / 1456.7 / 1772.6 ms | - | - |
| **Network-Only Byte Fetch** | p50 / p95 / p99 | **191.8 / 889.6 / 1112.5 ms** | 227.6 / 940.5 / 1135.1 ms | - | - |
| **CPU Parse Only** | p50 / p95 / p99 | **0.6 / 0.7 / 0.9 ms** | 2.2 / 2.5 / 2.6 ms | - | - |


**Performance vs polymarket-rs-client:**
- **21.4% faster** 
- **32.5% more consistent** 
- **4.2x faster** than Official Python Client

**Benchmark methodology**

We compared polyfill-rs with `rs-clob-client-v2` version `0.10.0` on an Apple M5 on December 27, 2026. Both clients requested `https://clob.polymarket.com/simplified-markets?next_cursor=MA==`. Across 10 fresh client pairs we timed construction plus the first request (cold) and the second request (warm). After five warmups per client we timed 100 pairs of typed requests with a 100 ms delay between requests. We alternated which client went first. Polyfill-rs reused the last page when the server confirmed it was unchanged. Network latency varied widely during this run.

The network-only row compares 100 full downloads per client without parsing. It uses the polyfill-rs HTTP client and `reqwest` with the SDK’s default headers. The CPU row compares the polyfill-rs parser with the SDK’s two-step decoder over 300 parses of the same 495,662-byte response. Deserializing directly into the SDK type took 1.0 / 1.1 / 1.1 ms at p50 / p95 / p99. The [legacy Fetch Markets comparison](https://github.com/floor-licker/polyfill-rs/blob/a63a170/examples/side_by_side_benchmark.rs) used different clients.

```sh
POLYMARKET_BENCH_ITERATIONS=100 POLYMARKET_BENCH_WARMUPS=5 POLYMARKET_BENCH_PARSE_ITERATIONS=300 \
  cargo run --release --locked --example official_client_side_by_side_benchmark --features official-client-benchmark
```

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

For automatic market feed recovery, start with a new stream and keep polling it.

```rust
use futures::StreamExt;
use polyfill_rs::{BookStreamEvent, ReconnectConfig, WebSocketStream};

let mut feed = WebSocketStream::new(market_url)
    .with_order_metadata(&client)
    .reconnecting_books(&books, assets, ReconnectConfig::default())?;
while let Some(event) = feed.next().await {
    match event? {
        BookStreamEvent::Update { ready: true, .. } => { /* check freshness and sequence */ }
        _ => { /* pause trading */ }
    }
}
```

The feed clears the books on disconnect and requests new snapshots for all assets on each connection. It retries with backoff on transport failures and after 30 seconds without a text `PONG` or a required snapshot. An exhausted retry budget ends the stream with an error. Dropping a book applier also clears its subscribed books. Account state needs separate recovery. Reconcile open orders and fills before resuming a strategy.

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
