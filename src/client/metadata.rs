//! Bounded per-client metadata. Invalidation detaches pending reads as well as
//! completed values so an old HTTP response cannot repopulate a new entry.
use super::local_book::MarketInputs;
use crate::errors::{PolyfillError, Result};
use crate::types::OrderBookSummary;
use futures::{stream::FuturesUnordered, StreamExt};
use lru::LruCache;
use parking_lot::Mutex;
use rust_decimal::Decimal;
use std::collections::HashSet;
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
    started_at: Instant,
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
    last_used: Option<Instant>,
    background: bool,
}

impl<T> Entry<T> {
    fn begin(&mut self, background: bool) -> Arc<Lookup<T>> {
        let pending = Arc::new(OnceCell::new());
        self.observed_during_read = None;
        self.background = background;
        self.pending = Arc::downgrade(&pending);
        pending
    }

    fn due(&self, origin: &str, ttl: Duration, ahead: Duration) -> bool {
        self.origin == origin
            && self.last_used.is_some_and(|used| used.elapsed() < ttl)
            && self.pending.strong_count() == 0
            && !self.invalidated.load(Ordering::Acquire)
            && self.cached.as_ref().is_some_and(|(start, _)| {
                let age = start.elapsed();
                age >= ttl.saturating_sub(ahead) && age < ttl
            })
    }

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
        self.lookup(origin, key, ttl, false, fetch).await
    }

    async fn lookup(
        &self,
        origin: &str,
        key: &str,
        ttl: Duration,
        background: bool,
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
                        last_used: None,
                        background: false,
                    },
                );
            }
            let entry = entries
                .get_mut(key)
                .expect("entry was just inserted or found");
            if !background && !ttl.is_zero() {
                entry.last_used = Some(Instant::now());
            }
            let pending = entry.pending.upgrade();
            // Explicit refreshes still block readers. Only a speculative refresh
            // can run alongside hits on the previous, unexpired value.
            if pending.is_none() || entry.background {
                if let Some((start, value)) = &entry.cached {
                    if start.elapsed() < ttl {
                        return Ok(Snapshot {
                            started_at: *start,
                            value: value.clone(),
                            invalidated: entry.invalidated.clone(),
                        });
                    }
                }
            }
            pending.unwrap_or_else(|| entry.begin(background))
        };
        self.resolve(key, lookup, fetch).await
    }

    async fn watch<'a, F: Future<Output = Result<T>>>(
        &self,
        origin: &str,
        keys: &HashSet<&'a str>,
        ttl: Duration,
        ahead: Duration,
        fetch: impl Fn(&'a str) -> F,
    ) -> Result<()> {
        let slots = tokio::sync::Semaphore::new(4);
        let age = ttl - ahead;
        let mut workers = FuturesUnordered::new();
        for &key in keys {
            let (slots, fetch) = (&slots, &fetch);
            workers.push(async move {
                loop {
                    let slot = slots.acquire().await.expect("private semaphore stays open");
                    let snapshot = self
                        .lookup(origin, key, age, true, timed_refresh(ttl, fetch(key)))
                        .await?;
                    drop(slot);
                    // Measure from the request start. Recheck for invalidation
                    // between deadlines without holding a network slot asleep.
                    let remaining = age.saturating_sub(snapshot.started_at.elapsed());
                    let wait = remaining.min(ahead / 2).max(Duration::from_millis(1));
                    tokio::time::sleep(wait).await;
                }
            });
        }
        // Each worker runs until an error. Dropping the set cancels the rest.
        workers.next().await.expect("validated nonempty watch list")
    }

    fn due_keys(&self, origin: &str, ttl: Duration, ahead: Duration) -> Vec<String> {
        self.0
            .lock()
            .iter()
            .filter(|(_, entry)| entry.due(origin, ttl, ahead))
            .map(|(key, _)| key.clone())
            .collect()
    }

    async fn refresh(
        &self,
        origin: &str,
        key: &str,
        ttl: Duration,
        ahead: Duration,
        fetch: impl Future<Output = Result<T>>,
    ) -> Result<()> {
        let lookup = {
            let mut entries = self.0.lock();
            // Recheck after waiting for a concurrency slot. Never recreate an
            // invalidated entry or promote idle tokens in the LRU.
            let Some(entry) = entries.peek_mut(key).filter(|e| e.due(origin, ttl, ahead)) else {
                return Ok(());
            };
            entry.begin(true)
        };
        // An expired foreground reader may join us. Do not let it consume a
        // response that has already outlived its own cache lifetime.
        self.resolve(key, lookup, timed_refresh(ttl, fetch))
            .await
            .map(|_| ())
    }

    async fn resolve(
        &self,
        key: &str,
        lookup: Arc<Lookup<T>>,
        fetch: impl Future<Output = Result<T>>,
    ) -> Result<Snapshot<T>> {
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
                    started_at: start,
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

async fn timed_refresh<T>(ttl: Duration, fetch: impl Future<Output = Result<T>>) -> Result<T> {
    let started = Instant::now();
    match tokio::time::timeout(ttl, fetch).await {
        Ok(result) if started.elapsed() < ttl => result,
        _ => Err(PolyfillError::timeout(ttl, "background metadata refresh")),
    }
}

impl super::ClobClient {
    /// Keep tick sizes and risk flags warm for tokens used by limit orders
    /// within the last cache lifetime. Run once per client in a Tokio task or
    /// `select!`. Dropping this future stops scheduling and cancels outstanding
    /// refreshes. No task is started by the client itself.
    ///
    /// With the default one-second lifetime, try a lead time of 200 ms.
    /// Requests start up to this far ahead of expiry. On failure the affected
    /// entry and prepared paths are invalidated. No read extends the deadline.
    pub async fn run_metadata_refresh(&self, refresh_ahead: Duration) -> Result<()> {
        self.validate_refresh_lead(refresh_ahead)?;
        let mut timer = tokio::time::interval((refresh_ahead / 2).max(Duration::from_millis(1)));
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            timer.tick().await;
            self.refresh_active_metadata(refresh_ahead).await;
        }
    }

    fn validate_refresh_lead(&self, ahead: Duration) -> Result<()> {
        if ahead.is_zero() || ahead > self.order_metadata_ttl / 2 {
            return Err(PolyfillError::validation(
                "Refresh lead time must be positive and at most half the metadata lifetime",
            ));
        }
        Ok(())
    }

    /// Prime and keep a fixed set of outcomes warm even between bursts of orders.
    /// Poll alongside your strategy. The first pass starts immediately. Drop
    /// the future to stop or change the set. An error stops the worker and is
    /// returned to the caller. Expired metadata never becomes a cache hit.
    ///
    /// Allow enough lead time for four concurrent requests per field.
    /// V3 only fetches tick sizes. No worker starts automatically.
    pub async fn run_token_metadata_refresh(
        &self,
        tokens: &[String],
        ahead: Duration,
    ) -> Result<()> {
        self.validate_refresh_lead(ahead)?;
        let keys: HashSet<_> = tokens.iter().map(String::as_str).collect();
        if keys.is_empty() || keys.len() > CAPACITY || keys.iter().any(|id| id.trim().is_empty()) {
            return Err(PolyfillError::validation(
                "Provide between 1 and 1024 distinct nonempty outcome IDs",
            ));
        }
        let ttl = self.order_metadata_ttl;
        let tick = self
            .order_metadata
            .ticks
            .watch(&self.base_url, &keys, ttl, ahead, |key| {
                self.fetch_tick_size(key)
            });
        if self.exchange == crate::Exchange::V3 {
            return tick.await;
        }

        let risk = self
            .order_metadata
            .risks
            .watch(&self.base_url, &keys, ttl, ahead, |key| {
                self.fetch_neg_risk(key)
            });
        tokio::try_join!(tick, risk)?;
        Ok(())
    }

    async fn refresh_active_metadata(&self, ahead: Duration) {
        let ttl = self.order_metadata_ttl;
        let origin = &self.base_url;
        let cache = &self.order_metadata;
        let ticks = cache.ticks.due_keys(origin, ttl, ahead);
        let risks = cache.risks.due_keys(origin, ttl, ahead);
        let tick_reads = async {
            let mut pending = FuturesUnordered::new();
            for key in ticks {
                if pending.len() == 4 {
                    pending.next().await;
                }
                pending.push(async move {
                    let result = cache
                        .ticks
                        .refresh(origin, &key, ttl, ahead, self.fetch_tick_size(&key))
                        .await;
                    if let Err(error) = result {
                        tracing::warn!(%error, token = key, "Tick size refresh failed");
                    }
                });
            }
            while pending.next().await.is_some() {}
        };
        let risk_reads = async {
            let mut pending = FuturesUnordered::new();
            for key in risks {
                if pending.len() == 4 {
                    pending.next().await;
                }
                pending.push(async move {
                    let result = cache
                        .risks
                        .refresh(origin, &key, ttl, ahead, self.fetch_neg_risk(&key))
                        .await;
                    if let Err(error) = result {
                        tracing::warn!(%error, token = key, "Negative risk refresh failed");
                    }
                });
            }
            while pending.next().await.is_some() {}
        };
        tokio::join!(tick_reads, risk_reads);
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
        restriction @ TradingRestricted { .. } => restriction.clone(),
        Validation { message, field } => Validation {
            message: message.clone(),
            field: field.clone(),
        },
        api @ Api { .. } => api.clone(),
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

    const AHEAD: Duration = Duration::from_millis(200);

    #[tokio::test(start_paused = true)]
    async fn hits_do_not_wait_for_background_reads_but_expired_orders_join_them() {
        let cache = Cache::default();
        let old = cache
            .get("host", "123", TTL, async { Ok(1) })
            .await
            .unwrap();
        assert!(cache.due_keys("host", TTL, AHEAD).is_empty());
        tokio::time::advance(TTL - AHEAD).await;
        assert_eq!(cache.due_keys("host", TTL, AHEAD), ["123"]);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut read =
            Box::pin(cache.refresh("host", "123", TTL, AHEAD, async { Ok(rx.await.unwrap()) }));
        assert!(futures::poll!(&mut read).is_pending());
        let hit = cache
            .get("host", "123", TTL, async { panic!("must hit") })
            .await
            .unwrap();
        assert_eq!(hit.value, 1);
        cache
            .refresh("host", "123", TTL, AHEAD, async { panic!("duplicate") })
            .await
            .unwrap();
        tokio::time::advance(AHEAD).await;
        let mut order = Box::pin(cache.get("host", "123", TTL, async { panic!("must join") }));
        assert!(futures::poll!(&mut order).is_pending());
        tx.send(2).unwrap();
        read.await.unwrap();
        assert_eq!(order.await.unwrap().value, 2);
        assert!(old.value().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_refresh_cannot_supply_expired_data_to_an_order() {
        let cache = Cache::default();
        let old = cache
            .get("host", "123", TTL, async { Ok(true) })
            .await
            .unwrap();
        tokio::time::advance(TTL - AHEAD).await;
        let mut refresh =
            Box::pin(cache.refresh("host", "123", TTL, AHEAD, std::future::pending()));
        assert!(futures::poll!(&mut refresh).is_pending());
        tokio::time::advance(AHEAD).await;
        let mut order = Box::pin(cache.get("host", "123", TTL, async { panic!("must join") }));
        assert!(futures::poll!(&mut order).is_pending());
        tokio::time::advance(TTL - AHEAD).await;
        assert!(matches!(refresh.await, Err(PolyfillError::Timeout { .. })));
        assert!(matches!(order.await, Err(PolyfillError::Timeout { .. })));
        assert!(old.value().is_err());
        assert!(
            !cache
                .get("host", "123", TTL, async { Ok(false) })
                .await
                .unwrap()
                .value
        );
    }

    #[tokio::test(start_paused = true)]
    async fn background_failure_and_invalidation_do_not_restore_old_values() {
        let cache = Cache::default();
        let old = cache
            .get("host", "123", TTL, async { Ok(1) })
            .await
            .unwrap();
        tokio::time::advance(TTL - AHEAD).await;
        assert!(cache
            .refresh("host", "123", TTL, AHEAD, async { Err(changed()) })
            .await
            .is_err());
        assert!(old.value().is_err());
        cache
            .get("host", "123", TTL, async { Ok(2) })
            .await
            .unwrap();
        tokio::time::advance(TTL - AHEAD).await;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut read =
            Box::pin(cache.refresh("host", "123", TTL, AHEAD, async { Ok(rx.await.unwrap()) }));
        assert!(futures::poll!(&mut read).is_pending());
        cache.invalidate("123");
        cache
            .refresh("host", "123", TTL, AHEAD, async { panic!("removed") })
            .await
            .unwrap();
        tx.send(3).unwrap();
        assert!(read.await.is_err());
        assert_eq!(
            cache
                .get("host", "123", TTL, async { Ok(4) })
                .await
                .unwrap()
                .value,
            4
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_the_refresh_loop_releases_pending_reads() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = ClobClient::new(&url);
        let cache = &client.order_metadata.risks;
        cache
            .get(&url, "123", TTL, async { Ok(true) })
            .await
            .unwrap();
        let mut worker = Box::pin(client.run_metadata_refresh(AHEAD));
        assert!(futures::poll!(&mut worker).is_pending());
        tokio::time::advance(TTL - AHEAD).await;
        assert!(futures::poll!(&mut worker).is_pending());
        assert!(cache.due_keys(&url, TTL, AHEAD).is_empty());
        drop(worker);
        assert_eq!(cache.due_keys(&url, TTL, AHEAD), ["123"]);
    }

    #[tokio::test]
    async fn background_http_refresh_warms_both_fields_then_stops_for_idle_tokens() {
        let mut server = mockito::Server::new_async().await;
        let tick = server
            .mock("GET", "/tick-size?token_id=123")
            .with_body(r#"{"minimum_tick_size":"0.01"}"#)
            .expect(2)
            .create_async()
            .await;
        let risk = server
            .mock("GET", "/neg-risk?token_id=123")
            .with_body(r#"{"neg_risk":false}"#)
            .expect(2)
            .create_async()
            .await;
        let client = ClobClient::new(&server.url()).with_order_metadata_ttl(TTL);
        client
            .get_filled_order_options("123", None, TTL)
            .await
            .unwrap();
        tokio::time::pause();
        tokio::time::advance(TTL - AHEAD).await;
        tokio::time::resume();
        client.refresh_active_metadata(AHEAD).await;
        tokio::time::pause();
        tokio::time::advance(TTL - AHEAD).await;
        assert!(client
            .order_metadata
            .ticks
            .due_keys(&client.base_url, TTL, AHEAD)
            .is_empty());
        tokio::time::resume();
        client
            .get_filled_order_options("123", None, TTL)
            .await
            .unwrap();
        tick.assert_async().await;
        risk.assert_async().await;
        assert!(client.run_metadata_refresh(Duration::ZERO).await.is_err());
        assert!(client.run_metadata_refresh(TTL).await.is_err());
    }

    async fn wait_for_refresh(
        client: &ClobClient,
        mut worker: impl Future<Output = Result<()>> + Unpin,
    ) {
        fn fresh<T>(cache: &Cache<T>) -> bool {
            let entries = cache.0.lock();
            entries
                .peek("123")
                .and_then(|e| e.cached.as_ref())
                .is_some_and(|(start, _)| start.elapsed() < TTL - AHEAD)
        }
        let cache = &client.order_metadata;
        tokio::select! {
            result = &mut worker => panic!("refresh exited: {result:?}"),
            _ = tokio::time::sleep(TTL) => panic!("no refresh"),
            _ = async {
                while !fresh(&cache.ticks) || (client.exchange != crate::Exchange::V3 && !fresh(&cache.risks)) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    }

    #[tokio::test]
    async fn watched_tokens_stay_warm_while_idle_and_respect_invalidation() {
        let mut server = mockito::Server::new_async().await;
        let tick = server
            .mock("GET", "/tick-size?token_id=123")
            .with_body(r#"{"minimum_tick_size":"0.01"}"#)
            .expect(4)
            .create_async()
            .await;
        let risk = server
            .mock("GET", "/neg-risk?token_id=123")
            .with_body(r#"{"neg_risk":false}"#)
            .expect(3)
            .create_async()
            .await;
        let client = ClobClient::new(&server.url());
        let keys = ["123".to_owned()];
        let mut worker = Box::pin(client.run_token_metadata_refresh(&keys, AHEAD));
        for round in 0..3 {
            if round > 0 {
                tokio::time::pause();
                tokio::time::advance(TTL - AHEAD).await;
                tokio::time::resume();
            }
            wait_for_refresh(&client, &mut worker).await;
        }
        drop(worker);
        let options = client
            .get_filled_order_options("123", None, TTL)
            .await
            .unwrap();
        client.invalidate_order_metadata("123");
        assert!(options.tick.value().is_err());
        let v3 = client.for_exchange(crate::Exchange::V3);
        let mut worker = Box::pin(v3.run_token_metadata_refresh(&keys, AHEAD));
        wait_for_refresh(&v3, &mut worker).await;
        tick.assert_async().await;
        risk.assert_async().await;
        assert!(client.run_token_metadata_refresh(&[], AHEAD).await.is_err());
    }

    fn in_flight<T>(cache: &Cache<T>) -> usize {
        cache
            .0
            .lock()
            .iter()
            .filter(|(_, e)| e.pending.strong_count() > 0)
            .count()
    }

    #[tokio::test]
    async fn watched_reads_are_bounded_and_cancelled_on_drop() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = ClobClient::new(&format!("http://{}", listener.local_addr().unwrap()));
        let keys: Vec<_> = (0..10).map(|i| i.to_string()).collect();
        let mut worker = Box::pin(client.run_token_metadata_refresh(&keys, AHEAD));
        assert!(futures::poll!(&mut worker).is_pending());
        let cache = &client.order_metadata;
        assert_eq!(in_flight(&cache.risks), 4);
        assert_eq!(in_flight(&cache.ticks), 4);
        drop(worker);
        assert_eq!(in_flight(&cache.risks), 0);
        assert_eq!(in_flight(&cache.ticks), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn watched_refresh_uses_the_first_due_field_between_poll_ticks() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap());
        let client = ClobClient::new(&origin);
        let cache = &client.order_metadata;
        cache
            .risks
            .get(&origin, "123", TTL, async { Ok(false) })
            .await
            .unwrap();
        tokio::time::advance(Duration::from_millis(25)).await;
        cache
            .ticks
            .get(&origin, "123", TTL, async { Ok(Decimal::ONE) })
            .await
            .unwrap();

        // Risk is due at 800 ms and tick size at 825 ms. The regular worker
        // polls at 750 ms and 850 ms, so the first refresh must wake it early.
        tokio::time::advance(Duration::from_millis(725)).await;
        let keys = ["123".to_owned()];
        let mut worker = Box::pin(client.run_token_metadata_refresh(&keys, AHEAD));
        assert!(futures::poll!(&mut worker).is_pending());
        tokio::time::advance(Duration::from_millis(49)).await;
        assert!(futures::poll!(&mut worker).is_pending());
        assert_eq!(in_flight(&cache.risks), 0);

        tokio::time::advance(Duration::from_millis(2)).await;
        assert!(futures::poll!(&mut worker).is_pending());
        assert_eq!(in_flight(&cache.risks), 1);
        assert_eq!(in_flight(&cache.ticks), 0);

        // The risk request has no response. Tick refresh still starts on time.
        tokio::time::advance(Duration::from_millis(25)).await;
        assert!(futures::poll!(&mut worker).is_pending());
        assert_eq!(in_flight(&cache.ticks), 1);
    }

    #[tokio::test]
    async fn watched_token_worker_propagates_refresh_errors() {
        let mut server = mockito::Server::new_async().await;
        let tick = server
            .mock("GET", "/tick-size?token_id=1")
            .with_status(500)
            .expect(1)
            .create_async()
            .await;
        let client = ClobClient::new(&server.url()).for_exchange(crate::Exchange::V3);
        let task = tokio::spawn(async move {
            client
                .run_token_metadata_refresh(&["1".into(), "1".into()], AHEAD)
                .await
        });
        assert!(task.await.unwrap().is_err());
        tick.assert_async().await;
    }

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
        for error in [slow.await.unwrap_err(), waiter.await.unwrap_err()] {
            assert!(!error.is_critical(), "{error}");
            assert!(matches!(error, PolyfillError::Validation { .. }));
        }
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

    #[test]
    fn shared_validation_errors_preserve_the_message_and_field() {
        let error = Arc::new(PolyfillError::Validation {
            message: "Invalid tick size".into(),
            field: Some("tick_size".into()),
        });
        for error in [lookup_error(error.clone()), lookup_error(error)] {
            let PolyfillError::Validation { message, field } = error else {
                panic!("Expected validation error, got {error}");
            };
            assert_eq!(message, "Invalid tick size");
            assert_eq!(field.as_deref(), Some("tick_size"));
        }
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

    #[cfg(feature = "stream")]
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
