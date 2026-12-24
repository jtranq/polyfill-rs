//! Bounded per-client metadata. Invalidation detaches pending reads as well as
//! completed values so an old HTTP response cannot repopulate a new entry.
use super::local_book::MarketInputs;
use crate::errors::{PolyfillError, Result};
use crate::types::OrderBookSummary;
use lru::LruCache;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;
use tokio::sync::OnceCell;
use tokio::time::Instant;

const CAPACITY: usize = 1024;

#[derive(Default, Debug)]
pub(crate) struct TokenCache {
    pub(super) ticks: Cache<Decimal>,
    pub(super) risks: Cache<bool>,
    pub(super) markets: Cache<MarketInputs>,
}

impl TokenCache {
    pub(crate) fn invalidate(&self, token: &str) {
        self.ticks.invalidate(token);
        self.risks.invalidate(token);
        self.markets.invalidate(token);
    }

    pub(super) fn check_book(&self, book: &OrderBookSummary) {
        self.check_limit_inputs(book);
        self.markets
            .check_observation(&book.asset_id, &MarketInputs::from(book));
    }

    pub(super) fn check_limit_inputs(&self, book: &OrderBookSummary) {
        self.ticks
            .check_observation(&book.asset_id, &book.tick_size);
        self.risks.check_observation(&book.asset_id, &book.neg_risk);
    }
}

#[derive(Clone, Debug)]
pub(super) struct Snapshot<T> {
    value: T,
    pub(super) invalidated: Arc<AtomicBool>,
}

impl<T> Snapshot<T> {
    pub(super) fn value(&self) -> Result<&T> {
        if self.invalidated.load(Ordering::Acquire) {
            return Err(changed());
        }
        Ok(&self.value)
    }
}

fn changed() -> PolyfillError {
    PolyfillError::validation("Order metadata changed during lookup, refresh before signing")
}

type Lookup<T> = OnceCell<std::result::Result<Snapshot<T>, Arc<PolyfillError>>>;

#[derive(Debug)]
struct Entry<T> {
    origin: String,
    cached: Option<(Instant, T)>,
    invalidated: Arc<AtomicBool>,
    // A cancelled initializer leaves no live request. Another waiter can take over.
    pending: Weak<Lookup<T>>,
    observed_during_read: Option<T>,
}

impl<T> Entry<T> {
    fn invalidate(&self) {
        self.invalidated.store(true, Ordering::Release);
    }
}

#[derive(Debug)]
pub(super) struct Cache<T>(Mutex<LruCache<String, Entry<T>>>);

impl<T> Default for Cache<T> {
    fn default() -> Self {
        // Grow on demand instead of allocating the full capacity for every client.
        Self(Mutex::new(LruCache::unbounded()))
    }
}

impl<T: Clone + PartialEq> Cache<T> {
    pub(super) fn clear(&self) {
        let mut entries = self.0.lock();
        for (_, entry) in entries.iter() {
            entry.invalidate();
        }
        entries.clear();
    }

    fn invalidate(&self, key: &str) {
        if let Some(entry) = self.0.lock().pop(key) {
            entry.invalidate();
        }
    }

    // A concurrent book read may have started before the observed change.
    // In that case discard the pending preparation as well.
    pub(super) fn check_field(&self, key: &str, conflicts: impl FnOnce(&T) -> bool) {
        let entries = self.0.lock();
        if let Some(entry) = entries.peek(key) {
            if entry.pending.strong_count() != 0
                || entry
                    .cached
                    .as_ref()
                    .is_some_and(|(_, value)| conflicts(value))
            {
                entry.invalidate();
            }
        }
    }

    // A REST book can disprove cached data. Never seed the cache from a book
    // that may itself have been in flight before the last invalidation.
    pub(super) fn check_observation(&self, key: &str, observed: &T) {
        let mut entries = self.0.lock();
        if let Some(entry) = entries.peek_mut(key) {
            if entry
                .cached
                .as_ref()
                .is_some_and(|(_, value)| value != observed)
            {
                entry.invalidate();
            } else if entry.pending.strong_count() != 0 {
                entry.observed_during_read = Some(observed.clone());
            }
        }
    }

    pub(super) async fn get(
        &self,
        origin: &str,
        key: &str,
        ttl: Duration,
        fetch: impl Future<Output = Result<T>>,
    ) -> Result<Snapshot<T>> {
        let lookup = {
            let mut entries = self.0.lock();
            if !entries
                .peek(key)
                .is_some_and(|e| e.origin == origin && !e.invalidated.load(Ordering::Acquire))
            {
                if let Some(old) = entries.pop(key) {
                    old.invalidate();
                }
                if entries.len() == CAPACITY {
                    if let Some((_, old)) = entries.pop_lru() {
                        old.invalidate();
                    }
                }
                entries.put(
                    key.to_owned(),
                    Entry {
                        origin: origin.to_owned(),
                        cached: None,
                        invalidated: Arc::default(),
                        pending: Weak::new(),
                        observed_during_read: None,
                    },
                );
            }
            let entry = entries
                .get_mut(key)
                .expect("entry was just inserted or found");
            if let Some(pending) = entry.pending.upgrade() {
                pending
            } else {
                if let Some((start, value)) = &entry.cached {
                    if start.elapsed() < ttl {
                        return Ok(Snapshot {
                            value: value.clone(),
                            invalidated: entry.invalidated.clone(),
                        });
                    }
                }
                let pending = Arc::new(OnceCell::new());
                entry.observed_during_read = None;
                entry.pending = Arc::downgrade(&pending);
                pending
            }
        };
        let result = lookup
            .get_or_init(|| async {
                let start = Instant::now();
                let result = fetch.await;
                let mut entries = self.0.lock();
                let Some(entry) = entries.peek_mut(key).filter(|e| {
                    e.pending.as_ptr() == Arc::as_ptr(&lookup)
                        && !e.invalidated.load(Ordering::Acquire)
                }) else {
                    return Err(Arc::new(changed()));
                };
                entry.pending = Weak::new();
                let value = match result {
                    Ok(value) => value,
                    Err(err) => {
                        entry.invalidate();
                        return Err(Arc::new(err));
                    },
                };
                if entry
                    .observed_during_read
                    .take()
                    .is_some_and(|observed| observed != value)
                {
                    entry.invalidate();
                    return Err(Arc::new(changed()));
                }
                if entry.cached.as_ref().is_some_and(|(_, old)| old != &value) {
                    entry.invalidate();
                    entry.invalidated = Arc::default();
                }
                entry.cached = Some((start, value.clone()));
                Ok(Snapshot {
                    value,
                    invalidated: entry.invalidated.clone(),
                })
            })
            .await
            .clone();
        drop(lookup);
        result.map_err(lookup_error)
    }
}

// Preserve the HTTP error category and retry hints for every waiter. Errors
// with a boxed source cannot be cloned, so keep the original as their source.
fn lookup_error(error: Arc<PolyfillError>) -> PolyfillError {
    use PolyfillError::*;
    let error = match Arc::try_unwrap(error) {
        Ok(original) => return original,
        Err(shared) => shared,
    };
    match error.as_ref() {
        Api {
            status,
            message,
            error_code,
        } => Api {
            status: *status,
            message: message.clone(),
            error_code: error_code.clone(),
        },
        RateLimit {
            message,
            retry_after,
        } => RateLimit {
            message: message.clone(),
            retry_after: *retry_after,
        },
        Timeout {
            duration,
            operation,
        } => PolyfillError::timeout(*duration, operation),
        Network { message, .. } => PolyfillError::network(message, Arc::clone(&error)),
        Parse { message, .. } => PolyfillError::parse(message, Some(Box::new(Arc::clone(&error)))),
        Internal { message, .. } => PolyfillError::internal(message, Arc::clone(&error)),
        other => PolyfillError::internal(other.to_string(), Arc::clone(&error)),
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::ClobClient;

    const TTL: Duration = Duration::from_secs(1);

    #[tokio::test]
    async fn both_lookups_start_before_either_response() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = ClobClient::new(&format!("http://{}", listener.local_addr().unwrap()));
        let mut options = Box::pin(client.get_filled_order_options("123", None, TTL));
        assert!(futures::poll!(&mut options).is_pending());
        let ticks = client.order_metadata.ticks.0.lock();
        let risks = client.order_metadata.risks.0.lock();
        let tick = &ticks.peek("123").unwrap().pending;
        let risk = &risks.peek("123").unwrap().pending;
        assert!(tick.upgrade().is_some() && risk.upgrade().is_some());
        drop(options);
        assert!(tick.upgrade().is_none() && risk.upgrade().is_none());
    }

    #[tokio::test]
    async fn waiter_takes_over_when_the_first_caller_cancels() {
        let cache = Cache::<bool>::default();
        let mut first = Box::pin(cache.get("host", "123", TTL, std::future::pending()));
        let mut second = Box::pin(cache.get("host", "123", TTL, async { Ok(true) }));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert!(
            !cache
                .get("host", "456", TTL, async { Ok(false) })
                .await
                .unwrap()
                .value
        );
        drop(first);
        assert!(second.await.unwrap().value);
    }

    #[tokio::test(start_paused = true)]
    async fn expiry_is_measured_from_request_start_and_hits_do_not_extend_it() {
        let cache = Cache::default();
        let first = cache
            .get("host", "123", TTL, async {
                tokio::time::sleep(Duration::from_millis(600)).await;
                Ok(1)
            })
            .await
            .unwrap();
        assert_eq!(
            cache
                .get("host", "123", TTL, async { Ok(2) })
                .await
                .unwrap()
                .value,
            1
        );
        tokio::time::advance(Duration::from_millis(400)).await;
        assert_eq!(
            cache
                .get("host", "123", TTL, async { Ok(2) })
                .await
                .unwrap()
                .value,
            2
        );
        assert!(first.value().is_err());
        assert_eq!(
            cache
                .get("other", "123", TTL, async { Ok(3) })
                .await
                .unwrap()
                .value,
            3
        );
    }

    #[tokio::test]
    async fn invalidation_detaches_pending_and_completed_reads() {
        let cache = Cache::default();
        let first = cache
            .get("host", "123", TTL, async { Ok(1) })
            .await
            .unwrap();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut slow = Box::pin(cache.get("host", "123", Duration::ZERO, async {
            Ok(rx.await.unwrap())
        }));
        assert!(futures::poll!(&mut slow).is_pending());
        let mut waiter = Box::pin(cache.get("host", "123", TTL, async { panic!("must join") }));
        assert!(futures::poll!(&mut waiter).is_pending());
        cache.invalidate("123");
        assert!(first.value().is_err());
        let fresh = cache
            .get("host", "123", TTL, async { Ok(3) })
            .await
            .unwrap();
        tx.send(2).unwrap();
        assert!(slow.await.is_err());
        assert!(waiter.await.is_err());
        assert_eq!(
            cache
                .get("host", "123", TTL, async { panic!("must hit") })
                .await
                .unwrap()
                .value,
            3
        );
        cache.clear();
        assert!(fresh.value().is_err());
    }

    #[tokio::test]
    async fn an_observation_can_disprove_a_pending_first_read() {
        let cache = Cache::default();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut slow = Box::pin(cache.get("host", "123", TTL, async { Ok(rx.await.unwrap()) }));
        assert!(futures::poll!(&mut slow).is_pending());
        cache.check_observation("123", &2);
        tx.send(1).unwrap();
        assert!(slow.await.is_err());
        assert_eq!(
            cache
                .get("host", "123", TTL, async { Ok(3) })
                .await
                .unwrap()
                .value,
            3
        );
    }

    #[tokio::test]
    async fn a_book_gap_invalidates_only_the_affected_token() {
        use crate::{OrderBookManager, WebSocketStream, WsBookUpdateProcessor};

        let client = ClobClient::new("http://localhost");
        let cache = &client.order_metadata.risks;
        let affected = cache
            .get("host", "123", TTL, async { Ok(false) })
            .await
            .unwrap();
        let other = cache
            .get("host", "456", TTL, async { Ok(false) })
            .await
            .unwrap();
        let books = OrderBookManager::new(16);
        books.get_or_create_book("123").unwrap();
        let mut applier = WebSocketStream::new("ws://localhost")
            .with_order_metadata(&client)
            .into_book_applier(&books, WsBookUpdateProcessor::new(512));
        let frame = serde_json::json!([
            {"event_type":"book","asset_id":"123","timestamp":"1","epoch":"a","seq":1,"bids":[],"asks":[]},
            {"event_type":"price_change","timestamp":"2","price_changes":[
                {"asset_id":"123","price":"0.5","side":"BUY","size":"2","epoch":"a","seq":3}
            ]}
        ]);
        let stats = applier.apply_text_message(frame.to_string()).unwrap();
        assert_eq!(stats.resync_assets, ["123"]);
        assert!(affected.value().is_err());
        assert!(other.value().is_ok());
    }

    #[tokio::test]
    async fn evicted_metadata_cannot_be_used_to_sign() {
        let cache = Cache::default();
        let first = cache
            .get("host", "first", TTL, async { Ok(true) })
            .await
            .unwrap();
        for id in 0..CAPACITY {
            cache
                .get("host", &id.to_string(), TTL, async { Ok(true) })
                .await
                .unwrap();
        }
        assert!(first.value().is_err());
        assert_eq!(cache.0.lock().len(), CAPACITY);
    }
}
