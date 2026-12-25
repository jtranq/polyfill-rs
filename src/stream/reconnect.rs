//! Opt-in recovery for a fixed set of market subscriptions.
use super::*;
use crate::book::OrderBookManager;
use crate::errors::StreamErrorKind;
use futures::stream::BoxStream;

pub(super) const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
pub(super) const LIVENESS_TIMEOUT: Duration = Duration::from_secs(30);

/// Events from [`WebSocketStream::reconnecting_books`].
#[derive(Debug)]
pub enum BookStreamEvent {
    /// A new market subscription was sent. Wait for snapshots before trading.
    Subscribed,
    /// `ready` means every requested asset has received a snapshot since the
    /// last loss of continuity. Check freshness and sequence separately.
    Update {
        stats: WsBookApplyStats,
        ready: bool,
    },
    /// Books have been invalidated. Keep polling to reconnect.
    Retrying {
        attempt: u32,
        delay: Duration,
        error: PolyfillError,
    },
}

impl ReconnectConfig {
    pub(super) fn validate(&self) -> Result<()> {
        if self.base_delay > self.max_delay
            || !self.backoff_multiplier.is_finite()
            || self.backoff_multiplier < 1.0
            || Instant::now().checked_add(self.max_delay).is_none()
        {
            return Err(PolyfillError::validation("Invalid reconnect backoff"));
        }
        Ok(())
    }

    pub(super) fn retry_delay(&self, attempt: u32) -> Duration {
        let cfg = self;
        let seconds =
            cfg.base_delay.as_secs_f64() * cfg.backoff_multiplier.powf(f64::from(attempt));
        let capped = seconds.min(cfg.max_delay.as_secs_f64());
        Duration::from_secs_f64(capped * (0.5 + 0.5 * rand::random::<f64>()))
    }
}

struct Session<'a> {
    template: WebSocketStream,
    books: &'a OrderBookManager,
    assets: Vec<String>,
    config: ReconnectConfig,
    active: Option<WebSocketBookApplier<'a>>,
    attempts: u32,
    retry_at: Option<Instant>,
    connected_at: Instant,
    snapshot_deadline: Option<Instant>,
}

impl WebSocketStream {
    /// Subscribe a new market stream and recover automatically from close,
    /// transport errors, missing snapshots and missing text PONGs. Poll this
    /// stream continuously. Dropping it invalidates the subscribed books.
    ///
    /// Retries use capped exponential backoff with jitter. A full set of
    /// snapshots resets the retry count. After exhaustion the stream returns
    /// one error and ends. This does not recover the authenticated user feed.
    pub fn reconnecting_books<'a>(
        self,
        books: &'a OrderBookManager,
        assets: Vec<String>,
        config: ReconnectConfig,
    ) -> Result<BoxStream<'a, Result<BookStreamEvent>>> {
        if self.state != ConnectionState::Disconnected
            || assets.is_empty()
            || assets.iter().any(String::is_empty)
        {
            return Err(PolyfillError::validation(
                "Provide a new market stream and nonempty asset IDs",
            ));
        }
        config.validate()?;
        for asset in &assets {
            books.get_or_create_book(asset)?;
            books.with_book_mut(asset, |book| {
                book.invalidate();
                Ok(())
            })?;
            if let Some(cache) = &self.order_metadata {
                cache.invalidate(asset);
            }
        }
        let session = Session {
            template: self,
            books,
            assets,
            config,
            active: None,
            attempts: 0,
            retry_at: None,
            connected_at: Instant::now(),
            snapshot_deadline: None,
        };
        // Keep the pending read, handshake or backoff in the stream itself.
        // Cancelling next() in a select loop must not restart the operation.
        Ok(futures::stream::unfold(Some(session), |state| async move {
            let mut session = state?;
            match session.step().await {
                Ok(event) => Some((Ok(event), Some(session))),
                Err(error) => {
                    session.active.take();
                    if session.attempts >= session.config.max_retries {
                        return Some((Err(error), None));
                    }
                    let delay = session.config.retry_delay(session.attempts);
                    session.attempts += 1;
                    session.retry_at = Some(Instant::now() + delay);
                    let event = BookStreamEvent::Retrying {
                        attempt: session.attempts,
                        delay,
                        error,
                    };
                    Some((Ok(event), Some(session)))
                },
            }
        })
        .boxed())
    }
}

impl Session<'_> {
    async fn step(&mut self) -> Result<BookStreamEvent> {
        let Some(applier) = &mut self.active else {
            if let Some(when) = self.retry_at.take() {
                tokio::time::sleep_until(when).await;
            }
            let mut stream = WebSocketStream::new(&self.template.url);
            stream
                .order_metadata
                .clone_from(&self.template.order_metadata);
            tokio::time::timeout(
                CONNECT_TIMEOUT,
                stream.subscribe_market_channel(self.assets.clone()),
            )
            .await
            .map_err(|_| PolyfillError::timeout(CONNECT_TIMEOUT, "market subscription"))??;
            self.connected_at = Instant::now();
            self.snapshot_deadline = Some(self.connected_at + LIVENESS_TIMEOUT);
            self.active =
                Some(stream.into_book_applier(self.books, WsBookUpdateProcessor::new(4096)));
            return Ok(BookStreamEvent::Subscribed);
        };

        let stats = loop {
            let last_pong = applier
                .stream
                .last_heartbeat_response()
                .unwrap_or(self.connected_at);
            let pong_deadline = last_pong + LIVENESS_TIMEOUT;
            let now = Instant::now();
            if now >= pong_deadline {
                return Err(PolyfillError::timeout(LIVENESS_TIMEOUT, "market PONG"));
            }
            let deadline = self.snapshot_deadline.unwrap_or(pong_deadline);
            if now >= deadline {
                return Err(PolyfillError::timeout(LIVENESS_TIMEOUT, "market snapshot"));
            }
            tokio::select! {
                biased;
                result = applier.next() => break result.ok_or_else(|| PolyfillError::stream(
                    "Market socket closed", StreamErrorKind::ConnectionLost,
                ))??,
                // PONGs are consumed internally. Recheck the latest timestamp.
                _ = tokio::time::sleep_until(deadline.min(pong_deadline)) => {}
            }
        };
        if !stats.resync_assets.is_empty() {
            self.snapshot_deadline
                .get_or_insert_with(|| Instant::now() + LIVENESS_TIMEOUT);
        }
        if self.snapshot_deadline.is_some() && stats.book_messages > 0 {
            let ready = self.assets.iter().all(|asset| {
                self.books
                    .with_book_mut(asset, |b| Ok(b.ws_cursor != BookCursor::AwaitingSnapshot))
                    .unwrap_or(false)
            });
            if ready {
                self.snapshot_deadline = None;
                self.attempts = 0;
            }
        }
        Ok(BookStreamEvent::Update {
            stats,
            ready: self.snapshot_deadline.is_none(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    const BOOK: &str = r#"{"event_type":"book","market":"test","asset_id":"123","timestamp":"1","bids":[{"price":"0.50","size":"10"}],"asks":[],"epoch":"a","seq":5}"#;

    async fn accept(
        listener: &TcpListener,
    ) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
        let (socket, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(socket).await.unwrap();
        let text = socket.next().await.unwrap().unwrap().into_text().unwrap();
        let sub: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(sub["assets_ids"], serde_json::json!(["123", "456"]));
        assert_eq!(sub["initial_dump"], true);
        socket
    }

    fn connect<'a>(
        listener: &TcpListener,
        books: &'a OrderBookManager,
        retries: u32,
    ) -> BoxStream<'a, Result<BookStreamEvent>> {
        WebSocketStream::new(&format!("ws://{}", listener.local_addr().unwrap()))
            .reconnecting_books(
                books,
                vec!["123".into(), "456".into()],
                ReconnectConfig {
                    max_retries: retries,
                    base_delay: Duration::from_millis(2),
                    ..Default::default()
                },
            )
            .unwrap()
    }

    #[tokio::test]
    async fn close_reconnects_and_requires_fresh_snapshots_for_both_books() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let books = OrderBookManager::new(32);
        let mut feed = connect(&listener, &books, 1);
        let peer = tokio::spawn(async move {
            for i in 0..2 {
                let mut socket = accept(&listener).await;
                if i == 1 {
                    let delta = r#"{"event_type":"price_change","market":"test","timestamp":"2","price_changes":[{"asset_id":"123","price":"0.51","size":"9","side":"BUY","epoch":"a","seq":6}]}"#;
                    socket.send(Message::Text(delta.into())).await.unwrap();
                }
                socket
                    .send(Message::Text(
                        BOOK.replace("0.50", if i == 0 { "0.50" } else { "0.45" }),
                    ))
                    .await
                    .unwrap();
                socket
                    .send(Message::Text(BOOK.replace("123", "456")))
                    .await
                    .unwrap();
                socket.close(None).await.unwrap();
            }
        });
        for i in 0..2 {
            assert!(matches!(
                feed.next().await.unwrap().unwrap(),
                BookStreamEvent::Subscribed
            ));
            assert!(books.get_book("123").unwrap().bids.is_empty());
            for expected in [false, true] {
                let BookStreamEvent::Update { stats, ready } = feed.next().await.unwrap().unwrap()
                else {
                    panic!("expected fresh snapshot")
                };
                assert_eq!(stats.book_messages, 1);
                assert_eq!(ready, expected);
            }
            let book = books.get_book("123").unwrap();
            assert_eq!(book.bids.len(), 1);
            assert_eq!(
                book.bids[0].price,
                rust_decimal::Decimal::new(if i == 0 { 50 } else { 45 }, 2)
            );
            if i == 0 {
                assert!(matches!(
                    feed.next().await.unwrap().unwrap(),
                    BookStreamEvent::Retrying { attempt: 1, .. }
                ));
                assert_eq!(
                    books.get_book("123").unwrap().ws_cursor,
                    BookCursor::AwaitingSnapshot
                );
            }
        }
        drop(feed);
        assert!(books.get_book("456").unwrap().bids.is_empty());
        peer.await.unwrap();
    }

    #[tokio::test]
    async fn silent_peer_exhausts_retries_and_ends_stream() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let books = OrderBookManager::new(32);
        let mut feed = connect(&listener, &books, 0);
        let (first, _socket) = tokio::join!(feed.next(), accept(&listener));
        assert!(matches!(
            first.unwrap().unwrap(),
            BookStreamEvent::Subscribed
        ));
        tokio::time::pause();
        tokio::time::advance(LIVENESS_TIMEOUT).await;
        assert!(matches!(
            feed.next().await.unwrap(),
            Err(PolyfillError::Timeout { .. })
        ));
        assert!(feed.next().await.is_none());
    }

    #[tokio::test]
    async fn failed_connection_retries_are_bounded() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let books = OrderBookManager::new(32);
        let mut feed = connect(&listener, &books, 2);
        drop(listener);
        for expected in 1..=2 {
            let BookStreamEvent::Retrying { attempt, .. } = feed.next().await.unwrap().unwrap()
            else {
                panic!("expected retry")
            };
            assert_eq!(attempt, expected);
        }
        assert!(feed.next().await.unwrap().is_err());
        assert!(feed.next().await.is_none());
    }
}
