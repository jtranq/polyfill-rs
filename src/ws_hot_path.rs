//! Zero-allocation-ish WebSocket hot-path processing.
//!
//! This module is focused on the "decode + apply" path for WS `book` and `price_change` events:
//! after warmup, existing-level happy-path processing should not perform heap
//! allocation, reallocation, or deallocation.
//!
//! Important: using the current tokio-tungstenite transport, the *network layer*
//! may still allocate when producing `Message::Text(String)`. This module aims to
//! make the *processing* layer allocation-free so we can enforce it with tests.

use crate::book::{Micros, OrderBookManager, ParsedBookLevel, SnapshotHeader};
use crate::client::metadata::TokenCache;
use crate::errors::{PolyfillError, Result};
use crate::types::{ChangeAction, Price, Side, MAX_PRICE_TICKS, MIN_PRICE_TICKS};
use simd_json::prelude::{ValueAsScalar, ValueIntoString};
use std::collections::HashSet;

/// Summary of what happened while processing a WS payload.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct WsBookApplyStats {
    pub book_messages: usize,
    pub book_levels_applied: usize,
    /// Individual level changes applied in this payload.
    pub price_changes_applied: usize,
    /// Outcomes that lost continuity. Custom transports must request fresh snapshots.
    pub resync_assets: Vec<String>,
}

/// In-place WS market message processor built on `simd-json`'s tape API.
///
/// This avoids building a DOM (which allocates for arrays/objects) by decoding into a
/// reusable tape, then traversing it to extract the fields needed for order book updates.
pub struct WsBookUpdateProcessor {
    buffers: simd_json::Buffers,
    tape: Option<simd_json::Tape<'static>>,
    parsed_levels: Vec<ParsedBookLevel>,
}

impl WsBookUpdateProcessor {
    /// Create a new processor.
    ///
    /// `input_len_hint` should be set to the typical WS message size to reduce warmup reallocs.
    pub fn new(input_len_hint: usize) -> Self {
        Self {
            buffers: simd_json::Buffers::new(input_len_hint),
            // Store an empty tape with a `'static` lifetime so we can reuse its allocation.
            tape: Some(simd_json::Tape::null().reset()),
            parsed_levels: Vec::with_capacity((input_len_hint / 32).max(8)),
        }
    }

    /// Process a WS payload in-place (bytes will be mutated by the JSON parser).
    /// Request fresh snapshots for `resync_assets`. If parsing fails, the payload
    /// may contain changes for any subscribed book. Rebuild them before continuing.
    pub fn process_bytes(
        &mut self,
        bytes: &mut [u8],
        books: &OrderBookManager,
    ) -> Result<WsBookApplyStats> {
        self.process_subscribed(bytes, books, None, None)
    }

    pub(crate) fn process_subscribed(
        &mut self,
        bytes: &mut [u8],
        books: &OrderBookManager,
        assets: Option<&HashSet<String>>,
        metadata: Option<&TokenCache>,
    ) -> Result<WsBookApplyStats> {
        let mut tape = self
            .tape
            .take()
            .expect("WsBookUpdateProcessor tape must be present")
            .reset();

        let result = match simd_json::fill_tape(bytes, &mut self.buffers, &mut tape) {
            Ok(()) => {
                let root = tape.as_value();
                process_root_value(root, books, assets, &mut self.parsed_levels, metadata)
            },
            Err(e) => Err(PolyfillError::parse(
                "Failed to parse WebSocket JSON",
                Some(Box::new(e)),
            )),
        };

        // Reset the tape to detach lifetimes and keep capacity for reuse.
        self.tape = Some(tape.reset());
        result
    }

    /// Convenience: process an owned text message without allocating an additional buffer.
    pub fn process_text(
        &mut self,
        text: String,
        books: &OrderBookManager,
    ) -> Result<WsBookApplyStats> {
        let mut bytes = text.into_bytes();
        self.process_bytes(bytes.as_mut_slice(), books)
    }
}

fn process_root_value(
    value: simd_json::tape::Value<'_, '_>,
    books: &OrderBookManager,
    assets: Option<&HashSet<String>>,
    parsed_levels: &mut Vec<ParsedBookLevel>,
    metadata: Option<&TokenCache>,
) -> Result<WsBookApplyStats> {
    let mut stats = WsBookApplyStats::default();
    if let Some(obj) = value.as_object() {
        process_stream_object(obj, books, assets, parsed_levels, &mut stats, metadata)?;
    } else if let Some(arr) = value.as_array() {
        for elem in arr.iter() {
            if let Some(obj) = elem.as_object() {
                process_stream_object(obj, books, assets, parsed_levels, &mut stats, metadata)?;
            }
        }
    }
    Ok(stats)
}

fn process_stream_object(
    obj: simd_json::tape::Object<'_, '_>,
    books: &OrderBookManager,
    assets: Option<&HashSet<String>>,
    parsed_levels: &mut Vec<ParsedBookLevel>,
    stats: &mut WsBookApplyStats,
    metadata: Option<&TokenCache>,
) -> Result<()> {
    let Some(event @ ("book" | "price_change" | "tick_size_change")) =
        obj.get("event_type").and_then(|v| v.into_string())
    else {
        return Ok(());
    };
    if event == "tick_size_change" {
        if let Some(cache) = metadata {
            cache.invalidate(asset_id(&obj)?);
        }
        return Ok(());
    }
    let timestamp = obj
        .get("timestamp")
        .and_then(parse_u64)
        .ok_or_else(|| PolyfillError::parse("Missing or invalid timestamp", None))?;
    parsed_levels.clear();
    if event == "price_change" {
        let changes = obj
            .get("price_changes")
            .and_then(|v| v.as_array())
            .ok_or_else(|| PolyfillError::parse("Missing or invalid price_changes", None))?;
        return apply_changes(
            changes,
            timestamp,
            books,
            assets,
            parsed_levels,
            stats,
            metadata,
        );
    }

    let id = asset_id(&obj)?;
    if assets.is_some_and(|set| !set.contains(id)) {
        return Ok(());
    }
    let (epoch, seq) = sequence(&obj)?;
    let header = SnapshotHeader {
        timestamp,
        hash: obj.get("hash").and_then(|v| v.into_string()),
        epoch,
        seq,
    };
    stats.book_messages += 1;
    if !books.with_book_mut(id, |book| book.should_apply_snapshot(header))? {
        return Ok(());
    }

    for (key, side) in [("bids", Side::BUY), ("asks", Side::SELL)] {
        let levels = obj
            .get(key)
            .and_then(|v| v.as_array())
            .ok_or_else(|| PolyfillError::parse(format!("Missing or invalid {key}"), None))?;
        for level in levels.iter() {
            let level = level
                .as_object()
                .ok_or_else(|| PolyfillError::parse("Invalid level", None))?;
            parsed_levels.push(parse_level(side, &level)?);
        }
    }
    if books.with_book_mut(id, |book| {
        book.apply_ws_book_snapshot_fast(header, parsed_levels)
    })? {
        stats.book_levels_applied += parsed_levels.len();
        stats.resync_assets.retain(|asset| asset != id);
    }
    Ok(())
}

fn apply_changes(
    changes: simd_json::tape::Array<'_, '_>,
    timestamp: u64,
    books: &OrderBookManager,
    assets: Option<&HashSet<String>>,
    parsed_levels: &mut Vec<ParsedBookLevel>,
    stats: &mut WsBookApplyStats,
    metadata: Option<&TokenCache>,
) -> Result<()> {
    // Validate all prices and quantities before mutating any book. Reuse the
    // level buffer and borrow the asset and epoch strings from the tape.
    for entry in changes.iter() {
        let entry = entry
            .as_object()
            .ok_or_else(|| PolyfillError::parse("Invalid change", None))?;
        asset_id(&entry)?;
        let side = match entry.get("side").and_then(|v| v.into_string()) {
            Some("BUY") => Side::BUY,
            Some("SELL") => Side::SELL,
            _ => return Err(PolyfillError::parse("Invalid side", None)),
        };
        parsed_levels.push(parse_level(side, &entry)?);
    }
    for (entry, &level) in changes.iter().zip(parsed_levels.as_slice()) {
        let entry = entry.as_object().expect("validated change");
        let id = asset_id(&entry)?;
        if assets.is_some_and(|set| !set.contains(id)) {
            continue;
        }
        let (epoch, seq) = sequence(&entry)?;
        match books.apply_ws_change(id, level, timestamp, epoch, seq)? {
            ChangeAction::Apply => stats.price_changes_applied += 1,
            ChangeAction::Ignore => {},
            ChangeAction::Resubscribe => {
                if let Some(cache) = metadata {
                    cache.invalidate(id);
                }
                stats.resync_assets.push(id.to_owned());
            },
        }
    }
    Ok(())
}

fn asset_id<'a>(obj: &simd_json::tape::Object<'_, 'a>) -> Result<&'a str> {
    obj.get("asset_id")
        .and_then(|v| v.into_string())
        .ok_or_else(|| PolyfillError::parse("Missing asset_id", None))
}

fn sequence<'a>(obj: &simd_json::tape::Object<'_, 'a>) -> Result<(Option<&'a str>, Option<u64>)> {
    let epoch = match obj.get("epoch") {
        Some(value) if value.as_null().is_none() => Some(
            value
                .into_string()
                .ok_or_else(|| PolyfillError::parse("Invalid epoch", None))?,
        ),
        _ => None,
    };
    let seq = match obj.get("seq") {
        Some(value) if value.as_null().is_none() => {
            Some(parse_u64(value).ok_or_else(|| PolyfillError::parse("Invalid seq", None))?)
        },
        _ => None,
    };
    Ok((epoch, seq))
}

fn parse_u64(value: simd_json::tape::Value<'_, '_>) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.into_string().and_then(|s| s.parse().ok()))
}

fn parse_level(side: Side, obj: &simd_json::tape::Object<'_, '_>) -> Result<ParsedBookLevel> {
    let price = obj
        .get("price")
        .and_then(|v| v.into_string())
        .ok_or_else(|| PolyfillError::parse("Missing price", None))?;
    let size = obj
        .get("size")
        .and_then(|v| v.into_string())
        .ok_or_else(|| PolyfillError::parse("Missing size", None))?;
    Ok(ParsedBookLevel {
        side,
        price_ticks: parse_price_ticks_4dp(price)?,
        size_units: parse_qty_micros(size)?,
    })
}

#[inline]
fn parse_price_ticks_4dp(value: &str) -> Result<Price> {
    let scaled = parse_scaled::<4>(value)?;
    if scaled < MIN_PRICE_TICKS as u64 {
        return Err(PolyfillError::validation("Invalid price"));
    }
    if scaled > MAX_PRICE_TICKS as u64 {
        return Err(PolyfillError::validation("Invalid price"));
    }

    Ok(scaled as Price)
}

#[inline]
fn parse_qty_micros(value: &str) -> Result<Micros> {
    Micros::try_from(parse_scaled::<6>(value)?)
        .map_err(|_| PolyfillError::validation("Invalid size"))
}

#[inline]
fn parse_scaled<const PLACES: u32>(value: &str) -> Result<u64> {
    if value.is_empty() {
        return Err(PolyfillError::parse("invalid decimal", None));
    }

    let mut whole = 0u64;
    let mut frac = 0u64;
    let mut frac_digits = 0u32;
    let mut seen_dot = false;
    let mut seen_digit = false;

    for &byte in value.as_bytes() {
        match byte {
            b'0'..=b'9' => {
                seen_digit = true;
                let digit = (byte - b'0') as u64;
                if seen_dot {
                    if frac_digits >= PLACES {
                        if digit != 0 {
                            return Err(PolyfillError::parse("too many decimal places", None));
                        }
                    } else {
                        frac = frac
                            .checked_mul(10)
                            .and_then(|x| x.checked_add(digit))
                            .ok_or_else(|| PolyfillError::parse("scaled value overflow", None))?;
                        frac_digits += 1;
                    }
                } else {
                    whole = whole
                        .checked_mul(10)
                        .and_then(|x| x.checked_add(digit))
                        .ok_or_else(|| PolyfillError::parse("scaled value overflow", None))?;
                }
            },
            b'.' if !seen_dot => {
                seen_dot = true;
            },
            _ => return Err(PolyfillError::parse("invalid decimal", None)),
        }
    }

    if !seen_digit {
        return Err(PolyfillError::parse("invalid decimal", None));
    }

    while frac_digits < PLACES {
        frac *= 10;
        frac_digits += 1;
    }

    whole
        .checked_mul(10_u64.pow(PLACES))
        .and_then(|x| x.checked_add(frac))
        .ok_or_else(|| PolyfillError::parse("scaled value overflow", None))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{BookUpdate, OrderSummary};
    use rust_decimal_macros::dec;

    #[test]
    fn fixed_point_parser_matches_expected_price_ticks() {
        assert_eq!(parse_price_ticks_4dp("0.6543").unwrap(), 6543);
        assert_eq!(parse_price_ticks_4dp("1.0000").unwrap(), 10_000);
        assert_eq!(parse_price_ticks_4dp("1.000000").unwrap(), 10_000);
        assert!(parse_price_ticks_4dp("0.00005").is_err());
        assert!(parse_price_ticks_4dp("0").is_err());
        assert!(parse_price_ticks_4dp("-0.1").is_err());
    }

    #[test]
    fn fixed_point_parser_matches_expected_qty_units() {
        assert_eq!(parse_qty_micros("100.0").unwrap(), 100_000_000);
        assert_eq!(parse_qty_micros("0.0000").unwrap(), 0);
        assert_eq!(parse_qty_micros("1.234500").unwrap(), 1_234_500);
        assert!(parse_qty_micros("-50.5").is_err());
        assert_eq!(parse_qty_micros("0.000001").unwrap(), 1);
        assert!(parse_qty_micros("0.0000001").is_err());
    }

    #[test]
    fn processor_recovers_after_parse_and_validation_errors() {
        let books = OrderBookManager::new(10);
        books.get_or_create_book("test_asset_id").unwrap();
        let mut processor = WsBookUpdateProcessor::new(1024);

        let mut malformed_json = br#"{"event_type":"#.to_vec();
        assert!(processor
            .process_bytes(malformed_json.as_mut_slice(), &books)
            .is_err());

        let mut invalid_level = br#"{"event_type":"book","asset_id":"test_asset_id","market":"0xabc","timestamp":1000,"bids":[{"price":"0.75001","size":"1.0000"}],"asks":[]}"#.to_vec();
        assert!(processor
            .process_bytes(invalid_level.as_mut_slice(), &books)
            .is_err());

        let mut valid_update = br#"{"event_type":"book","asset_id":"test_asset_id","market":"0xabc","timestamp":1001,"bids":[{"price":"0.7500","size":"1.0000"}],"asks":[]}"#.to_vec();
        let stats = processor
            .process_bytes(valid_update.as_mut_slice(), &books)
            .unwrap();

        assert_eq!(stats.book_messages, 1);
        assert_eq!(stats.book_levels_applied, 1);
    }

    #[test]
    fn processor_error_keeps_existing_snapshot() {
        let books = OrderBookManager::new(10);
        books.get_or_create_book("test_asset_id").unwrap();
        books
            .apply_book_update(&BookUpdate {
                asset_id: "test_asset_id".to_string(),
                market: "0xabc".to_string(),
                timestamp: 1000,
                bids: vec![OrderSummary {
                    price: dec!(0.50),
                    size: dec!(10),
                }],
                asks: vec![OrderSummary {
                    price: dec!(0.60),
                    size: dec!(20),
                }],
                hash: None,
                epoch: None,
                seq: None,
            })
            .unwrap();

        let mut processor = WsBookUpdateProcessor::new(1024);
        let mut invalid_snapshot = br#"{"event_type":"book","asset_id":"test_asset_id","market":"0xabc","timestamp":1001,"bids":[{"price":"0.5100","size":"11.0000"},{"price":"0.51001","size":"12.0000"}],"asks":[{"price":"0.6100","size":"21.0000"}]}"#.to_vec();
        assert!(processor
            .process_bytes(invalid_snapshot.as_mut_slice(), &books)
            .is_err());

        let snapshot = books.get_book("test_asset_id").unwrap();
        assert_eq!(snapshot.sequence, 0);
        assert_eq!(snapshot.last_delta_sequence, 0);
        assert_eq!(snapshot.last_snapshot_timestamp_ms, 1000);
        assert_eq!(snapshot.timestamp.timestamp_millis(), 1000);
        assert_eq!(snapshot.bids.len(), 1);
        assert_eq!(snapshot.asks.len(), 1);
        assert_eq!(snapshot.bids[0].price, dec!(0.50));
        assert_eq!(snapshot.bids[0].size, dec!(10));
        assert_eq!(snapshot.asks[0].price, dec!(0.60));
        assert_eq!(snapshot.asks[0].size, dec!(20));
    }

    #[test]
    fn processor_missing_side_keeps_existing_snapshot() {
        let books = OrderBookManager::new(10);
        books.get_or_create_book("test_asset_id").unwrap();
        books
            .apply_book_update(&BookUpdate {
                asset_id: "test_asset_id".to_string(),
                market: "0xabc".to_string(),
                timestamp: 1000,
                bids: vec![OrderSummary {
                    price: dec!(0.50),
                    size: dec!(10),
                }],
                asks: vec![OrderSummary {
                    price: dec!(0.60),
                    size: dec!(20),
                }],
                hash: None,
                epoch: None,
                seq: None,
            })
            .unwrap();

        let mut processor = WsBookUpdateProcessor::new(1024);
        let mut missing_asks = br#"{"event_type":"book","asset_id":"test_asset_id","market":"0xabc","timestamp":1001,"bids":[{"price":"0.5100","size":"11.0000"}]}"#.to_vec();
        assert!(processor
            .process_bytes(missing_asks.as_mut_slice(), &books)
            .is_err());

        let snapshot = books.get_book("test_asset_id").unwrap();
        assert_eq!(snapshot.sequence, 0);
        assert_eq!(snapshot.last_delta_sequence, 0);
        assert_eq!(snapshot.last_snapshot_timestamp_ms, 1000);
        assert_eq!(snapshot.timestamp.timestamp_millis(), 1000);
        assert_eq!(snapshot.bids.len(), 1);
        assert_eq!(snapshot.asks.len(), 1);
        assert_eq!(snapshot.bids[0].price, dec!(0.50));
        assert_eq!(snapshot.asks[0].price, dec!(0.60));
    }

    #[test]
    fn processor_allows_same_timestamp_with_different_hash() {
        let books = OrderBookManager::new(10);
        books.get_or_create_book("test_asset_id").unwrap();
        let mut processor = WsBookUpdateProcessor::new(1024);

        let mut first = br#"{"event_type":"book","asset_id":"test_asset_id","market":"0xabc","timestamp":1000,"hash":"hash_a","bids":[{"price":"0.5000","size":"10.0000"}],"asks":[{"price":"0.6000","size":"20.0000"}]}"#.to_vec();
        let first_stats = processor
            .process_bytes(first.as_mut_slice(), &books)
            .unwrap();
        assert_eq!(first_stats.book_levels_applied, 2);

        let mut second = br#"{"event_type":"book","asset_id":"test_asset_id","market":"0xabc","timestamp":1000,"hash":"hash_b","bids":[{"price":"0.5100","size":"11.0000"}],"asks":[{"price":"0.6100","size":"21.0000"}]}"#.to_vec();
        let second_stats = processor
            .process_bytes(second.as_mut_slice(), &books)
            .unwrap();
        assert_eq!(second_stats.book_levels_applied, 2);

        let snapshot = books.get_book("test_asset_id").unwrap();
        assert_eq!(snapshot.sequence, 0);
        assert_eq!(snapshot.last_delta_sequence, 0);
        assert_eq!(snapshot.last_snapshot_timestamp_ms, 1000);
        assert_eq!(snapshot.timestamp.timestamp_millis(), 1000);
        assert_eq!(snapshot.bids[0].price, dec!(0.51));
        assert_eq!(snapshot.bids[0].size, dec!(11));
        assert_eq!(snapshot.asks[0].price, dec!(0.61));
        assert_eq!(snapshot.asks[0].size, dec!(21));

        let mut duplicate = br#"{"event_type":"book","asset_id":"test_asset_id","market":"0xabc","timestamp":1000,"hash":"hash_b","bids":[{"price":"0.5200","size":"12.0000"}],"asks":[{"price":"0.6200","size":"22.0000"}]}"#.to_vec();
        let duplicate_stats = processor
            .process_bytes(duplicate.as_mut_slice(), &books)
            .unwrap();
        assert_eq!(duplicate_stats.book_levels_applied, 0);

        let snapshot = books.get_book("test_asset_id").unwrap();
        assert_eq!(snapshot.bids[0].price, dec!(0.51));
        assert_eq!(snapshot.asks[0].price, dec!(0.61));
    }
}
