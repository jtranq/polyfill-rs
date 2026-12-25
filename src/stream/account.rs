//! Authenticated recovery. Subscribe before reading both REST snapshots so
//! updates that race the reads can be merged before publishing the result.
use super::reconnect::{CONNECT_TIMEOUT, LIVENESS_TIMEOUT};
use super::*;
use crate::errors::StreamErrorKind;
use crate::ClobClient;
use futures::stream::BoxStream;
use futures::FutureExt;
use std::collections::HashMap;

const MAX_BUFFERED: usize = 4096;

/// Replace the local view on each reconciliation. Trade records include
/// pending or failed settlements. Do not sum successive snapshots.
#[derive(Clone, Debug, Default)]
pub struct AccountSnapshot {
    pub open_orders: HashMap<String, OrderMessage>,
    pub trades: HashMap<String, TradeMessage>,
}

/// All quantities are cumulative or replacement values, never additive deltas.
#[derive(Debug)]
pub enum AccountEvent {
    /// Both paginated reads succeeded and buffered updates have been applied.
    Reconciled(AccountSnapshot),
    /// Replace this order by ID.
    Order(OrderMessage),
    /// Remove this order by ID.
    Closed(OrderMessage),
    /// Replace this trade by ID, including when only its settlement changed.
    Trade(TradeMessage),
    /// The previous view may be stale. Wait for a fresh reconciliation.
    Retrying {
        attempt: u32,
        delay: Duration,
        error: PolyfillError,
    },
}

#[derive(Default)]
struct Ledger {
    snapshot: AccountSnapshot,
    closed: HashSet<String>,
}

// Both feeds report last_update in seconds. The user feed can omit it
// and supply only the time of the message in milliseconds.
fn trade_time(trade: &TradeMessage) -> Option<Duration> {
    trade
        .last_update
        .map(Duration::from_secs)
        .or_else(|| trade.timestamp.map(Duration::from_millis))
}

impl Ledger {
    fn order(&mut self, mut update: OrderMessage) -> Option<AccountEvent> {
        if self.closed.contains(&update.id) {
            return None;
        }
        let orders = &mut self.snapshot.open_orders;
        if let Some(old) = orders.get(&update.id) {
            update.original_size = update.original_size.or(old.original_size);
            update.size_matched = update.size_matched.max(old.size_matched);
        }
        if update.msg_type.as_deref() == Some("CANCELLATION")
            || matches!(
                update.status.as_deref(),
                Some(
                    "CANCELED" | "CANCELLED" | "MATCHED" | "CANCELED_MARKET_RESOLVED" | "UNMATCHED"
                )
            )
            || matches!((update.original_size,update.size_matched),(Some(n),Some(m)) if n>rust_decimal::Decimal::ZERO && m>=n)
        {
            orders.remove(&update.id);
            self.closed.insert(update.id.clone());
            return Some(AccountEvent::Closed(update));
        }
        if let Some(old) = orders.get(&update.id) {
            if old == &update
                || (old.timestamp > update.timestamp && old.size_matched == update.size_matched)
            {
                return None;
            }
        }
        orders.insert(update.id.clone(), update.clone());
        Some(AccountEvent::Order(update))
    }

    fn trade(&mut self, mut trade: TradeMessage) -> Option<AccountEvent> {
        // REST may prefix the same statuses emitted by the user feed.
        if let Some(status) = trade
            .status
            .as_deref()
            .and_then(|s| s.strip_prefix("TRADE_STATUS_"))
        {
            trade.status = Some(status.to_owned());
        }
        let trades = &mut self.snapshot.trades;
        if let Some(old) = trades.get_mut(&trade.id) {
            let incoming = trade_time(&trade);
            let previous = trade_time(old);
            // A duplicate REST row can be newer than buffered status changes.
            if trade.status == old.status && incoming > previous {
                old.last_update = trade.last_update;
                old.timestamp = trade.timestamp;
            }
            // Confirmation can precede the original match. Keep its result
            // while allowing the late message to supply missing maker legs.
            let terminal =
                |t: &TradeMessage| matches!(t.status.as_deref(), Some("CONFIRMED" | "FAILED"));
            if terminal(old)
                || (!terminal(&trade)
                    && (incoming < previous
                        || (trade.status.as_deref() == Some("MATCHED")
                            && old.status.is_some()
                            && old.status != trade.status)))
            {
                trade.status.clone_from(&old.status);
                trade.last_update = old.last_update;
                trade.timestamp = old.timestamp;
                if old.transaction_hash.is_some() {
                    trade.transaction_hash.clone_from(&old.transaction_hash);
                }
            }
            if trade.maker_orders.is_empty() {
                trade.maker_orders.clone_from(&old.maker_orders);
            }
            if trade.taker_order_id.is_none() {
                trade.taker_order_id.clone_from(&old.taker_order_id);
            }
            if trade.transaction_hash.as_deref().is_none_or(str::is_empty) {
                trade.transaction_hash.clone_from(&old.transaction_hash);
            }
            if trade.trader_side.is_none() {
                trade.trader_side.clone_from(&old.trader_side);
            }
            if trade.match_time_micro.is_none() {
                trade.match_time_micro.clone_from(&old.match_time_micro);
            }
            if trade.status == old.status
                && trade.maker_orders == old.maker_orders
                && trade.match_time_micro == old.match_time_micro
                && trade.taker_order_id == old.taker_order_id
                && trade.transaction_hash == old.transaction_hash
                && trade.trader_side == old.trader_side
            {
                return None;
            }
        }
        trades.insert(trade.id.clone(), trade.clone());
        Some(AccountEvent::Trade(trade))
    }

    fn apply(&mut self, update: StreamMessage) -> Option<AccountEvent> {
        match update {
            StreamMessage::Order(order) => self.order(order),
            StreamMessage::Trade(trade) => self.trade(trade),
            _ => None,
        }
    }
}

struct Session<'a> {
    client: &'a ClobClient,
    url: &'a str,
    auth: WssAuth,
    after: u64,
    active: Option<WebSocketStream>,
    connected: Instant,
    queued: VecDeque<StreamMessage>,
    ledger: Ledger,
    attempts: u32,
    retry_at: Option<Instant>,
}

pub(crate) fn subscribe<'a>(
    client: &'a ClobClient,
    url: &'a str,
    auth: WssAuth,
    after: u64,
    config: ReconnectConfig,
) -> Result<BoxStream<'a, Result<AccountEvent>>> {
    config.validate()?;
    let session = Session {
        client,
        url,
        auth,
        after,
        active: None,
        connected: Instant::now(),
        queued: VecDeque::new(),
        ledger: Ledger::default(),
        attempts: 0,
        retry_at: None,
    };
    Ok(futures::stream::unfold(Some(session), move |state| {
        let config = config.clone();
        async move {
            let mut session = state?;
            match session.step().await {
                Ok(event) => Some((Ok(event), Some(session))),
                Err(error) => {
                    session.active.take();
                    session.queued.clear();
                    let handshake_failed = matches!(
                        error,
                        PolyfillError::Stream {
                            kind: StreamErrorKind::ConnectionFailed,
                            ..
                        }
                    );
                    if session.attempts >= config.max_retries
                        || !(handshake_failed || error.is_retryable())
                    {
                        return Some((Err(error), None));
                    }
                    let mut delay = config.retry_delay(session.attempts);
                    if let PolyfillError::RateLimit {
                        retry_after: Some(wait),
                        ..
                    } = &error
                    {
                        delay = delay.max(*wait);
                    }
                    session.attempts += 1;
                    session.retry_at = Instant::now().checked_add(delay);
                    if session.retry_at.is_none() {
                        return Some((Err(error), None));
                    }
                    Some((
                        Ok(AccountEvent::Retrying {
                            attempt: session.attempts,
                            delay,
                            error,
                        }),
                        Some(session),
                    ))
                },
            }
        }
    })
    .boxed())
}

impl Session<'_> {
    async fn step(&mut self) -> Result<AccountEvent> {
        let Some(socket) = self.active.as_mut() else {
            if let Some(when) = self.retry_at.take() {
                tokio::time::sleep_until(when).await;
            }
            return self.reconcile().await;
        };
        loop {
            // Poll the transport before each delivery, even with a backlog.
            // Only wait for the next frame when there is nothing to deliver.
            let buffered = !self.queued.is_empty();
            let read = read_batch(socket, self.connected, &mut self.queued);
            let result = if buffered {
                read.now_or_never().unwrap_or(Ok(()))
            } else {
                read.await
            };
            if self.connected.elapsed() >= LIVENESS_TIMEOUT
                && socket.last_heartbeat_response().is_some()
            {
                self.attempts = 0;
            }
            result?;
            while let Some(msg) = self.queued.pop_front() {
                if let Some(event) = self.ledger.apply(msg) {
                    return Ok(event);
                }
            }
        }
    }

    async fn reconcile(&mut self) -> Result<AccountEvent> {
        let mut socket = WebSocketStream::new(self.url).with_auth(self.auth.clone());
        tokio::time::timeout(CONNECT_TIMEOUT, socket.subscribe_user_channel(vec![]))
            .await
            .map_err(|_| PolyfillError::timeout(CONNECT_TIMEOUT, "user subscription"))??;
        self.connected = Instant::now();
        let params = TradeParams {
            id: None,
            maker_address: None,
            market: None,
            asset_id: None,
            before: None,
            after: Some(self.after),
        };
        let reads = async {
            tokio::try_join!(
                self.client.get_orders(None, None),
                self.client.get_trades(Some(&params), None)
            )
        };
        let reads = tokio::time::timeout(LIVENESS_TIMEOUT, reads);
        tokio::pin!(reads);
        let (orders, trades) = loop {
            tokio::select! {
                result = &mut reads => {
                    break result.map_err(|_| PolyfillError::timeout(LIVENESS_TIMEOUT, "account reconciliation"))??;
                },
                result = read_batch(&mut socket, self.connected, &mut self.queued) => result?,
            }
        };
        let trades = trades
            .into_iter()
            .map(serde_json::from_value::<TradeMessage>)
            .collect::<serde_json::Result<Vec<_>>>()?;
        // A missing order is no longer open. Its trade may still be settling.
        let mut previous = std::mem::take(&mut self.ledger.snapshot.open_orders);
        for o in orders {
            let mut matched = o.size_matched;
            if let Some(old) = previous.remove(&o.id) {
                matched = matched.max(old.size_matched.unwrap_or_default());
            }
            self.ledger.order(OrderMessage {
                id: o.id,
                market: o.market,
                asset_id: o.asset_id,
                side: o.side,
                price: o.price,
                msg_type: None,
                original_size: Some(o.original_size),
                size_matched: Some(matched),
                timestamp: None,
                associate_trades: Some(o.associate_trades),
                status: Some(o.status),
            });
        }
        self.ledger.closed.extend(previous.into_keys());
        for trade in trades {
            self.ledger.trade(trade);
        }
        for msg in self.queued.drain(..) {
            self.ledger.apply(msg);
        }
        self.active = Some(socket);
        Ok(AccountEvent::Reconciled(self.ledger.snapshot.clone()))
    }
}

fn lost(message: &str) -> PolyfillError {
    PolyfillError::stream(message, StreamErrorKind::ConnectionLost)
}

async fn read_batch(
    socket: &mut WebSocketStream,
    connected: Instant,
    queued: &mut VecDeque<StreamMessage>,
) -> Result<()> {
    loop {
        let deadline = socket.last_heartbeat_response().unwrap_or(connected) + LIVENESS_TIMEOUT;
        if Instant::now() >= deadline {
            return Err(PolyfillError::timeout(LIVENESS_TIMEOUT, "user PONG"));
        }
        tokio::select! {
            _ = tokio::time::sleep_until(deadline) => continue,
            text = futures::future::poll_fn(|cx| socket.poll_text(cx)) => {
                let text = text.ok_or_else(|| lost("User socket closed"))??;
                return enqueue_batch(queued, &text);
            }
        }
    }
}

// The general market decoder can skip malformed array elements. A missing
// private fill invalidates the whole view, so decode the complete frame first.
fn enqueue_batch(queued: &mut VecDeque<StreamMessage>, text: &str) -> Result<()> {
    let messages: Vec<StreamMessage> = if text.trim_start().starts_with('[') {
        serde_json::from_str(text)
    } else {
        serde_json::from_str(text).map(|m| vec![m])
    }
    .map_err(|_| lost("Malformed user feed message"))?;
    if queued.len() + messages.len() > MAX_BUFFERED {
        return Err(lost("User feed buffer overflow"));
    }
    if messages.iter().any(|m| match m {
        StreamMessage::Trade(t) => t.id.is_empty(),
        StreamMessage::Order(o) => o.id.is_empty(),
        _ => true,
    }) {
        return Err(lost("Invalid user feed batch"));
    }
    queued.extend(messages);
    Ok(())
}

#[cfg(test)]
mod tests;
