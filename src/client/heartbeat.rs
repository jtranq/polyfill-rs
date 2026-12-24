//! Opt-in cancellation of resting orders after loss of trading process liveness.
use super::*;
use futures::{stream::BoxStream, StreamExt};
use tokio::time::{sleep_until, timeout_at, Instant};

const PATH: &str = "/v1/heartbeats";
const INTERVAL: Duration = Duration::from_secs(5);
const EXPIRY: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(4);

#[derive(Deserialize)]
struct Reply {
    heartbeat_id: String,
    #[serde(default)]
    error_msg: Option<String>,
}

impl ClobClient {
    fn heartbeat_permit(&self) -> Result<tokio::sync::MutexGuard<'_, ()>> {
        if self.signer.is_none() || self.api_creds.is_none() {
            return Err(PolyfillError::auth(
                "Trading heartbeats require L2 authentication",
            ));
        }
        self.heartbeat_sender.try_lock().map_err(|_| {
            PolyfillError::validation("A heartbeat sender is already active on this client")
        })
    }

    /// Send an authenticated trading heartbeat. Pass `""` initially, then
    /// send the last accepted ID every five seconds. A server ID mismatch
    /// triggers one retry using the expected ID. Other failures propagate.
    ///
    /// **The first accepted request enables timeout cancellation for all open
    /// orders owned by this API key across processes and markets.** There is
    /// no disarm endpoint. See [`Self::trading_heartbeats`] for a managed loop.
    pub async fn post_heartbeat(&self, heartbeat_id: &str) -> Result<String> {
        let _permit = self.heartbeat_permit()?;
        self.send_heartbeat(heartbeat_id, Instant::now() + REQUEST_TIMEOUT)
            .await
    }

    /// Return an opt-in stream of accepted trading heartbeat IDs. The first
    /// poll starts sending. Poll continuously, including during shutdown until
    /// you have cancelled and verified your open orders. Use a single sender
    /// per API key. This client can only enforce that locally.
    ///
    /// **Stopping or dropping this stream leaves the exchange deadline active.**
    /// After ten seconds without acceptance the exchange can attempt to cancel
    /// all open orders for this key. Cancellation is best effort. A timeout or
    /// error ends this stream. Stop quoting and reconcile before restarting.
    /// A lost reply does not mean the exchange failed to accept the request.
    pub fn trading_heartbeats(&self) -> Result<BoxStream<'_, Result<String>>> {
        let permit = self.heartbeat_permit()?;
        // unfold retains in-flight requests across cancellation of next() in a
        // select loop. No detached task can keep a dead strategy's orders alive.
        let initial = (permit, String::new(), None::<Instant>);
        Ok(
            futures::stream::unfold(Some(initial), move |state| async move {
                let (permit, id, previous) = state?;
                if let Some(last) = previous {
                    sleep_until(last + INTERVAL).await;
                }
                let start = Instant::now();
                let mut deadline = start + REQUEST_TIMEOUT;
                if let Some(last) = previous {
                    deadline = deadline.min(last + EXPIRY);
                    if start >= deadline {
                        return Some((
                            Err(PolyfillError::timeout(EXPIRY, "trading heartbeat deadline")),
                            None,
                        ));
                    }
                }
                match self.send_heartbeat(&id, deadline).await {
                    Ok(id) => Some((Ok(id.clone()), Some((permit, id, Some(start))))),
                    Err(error) => Some((Err(error), None)),
                }
            })
            .boxed(),
        )
    }

    async fn send_heartbeat(&self, id: &str, deadline: Instant) -> Result<String> {
        let budget = deadline.saturating_duration_since(Instant::now());
        let accepted = timeout_at(deadline, self.heartbeat_request(id))
            .await
            .map_err(|_| PolyfillError::timeout(budget, "trading heartbeat"))??;
        // A ready response can win the timeout race after a runtime stall.
        if Instant::now() >= deadline {
            return Err(PolyfillError::timeout(budget, "trading heartbeat"));
        }
        Ok(accepted)
    }

    async fn heartbeat_request(&self, initial_id: &str) -> Result<String> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let credentials = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;
        let mut id = initial_id.to_owned();
        let mut retried = false;
        loop {
            let bytes = Self::serialize_json_body(&serde_json::json!({"heartbeat_id":id}))?;
            let headers =
                create_l2_headers_with_body_bytes(signer, credentials, "POST", PATH, Some(&bytes))?;
            let mut response = self
                .create_request_with_json_bytes(Method::POST, PATH, headers.into_iter(), bytes)
                .send()
                .await?;
            if response.status() == reqwest::StatusCode::BAD_REQUEST {
                let (body, truncated) = Self::error_excerpt(&mut response).await;
                if !retried && !truncated {
                    if let Ok(expected) = serde_json::from_str::<Reply>(&body) {
                        if expected.error_msg.as_deref() == Some("Invalid Heartbeat ID") {
                            // An expected ID can itself be empty after a legacy request.
                            id = expected.heartbeat_id;
                            retried = true;
                            continue;
                        }
                    }
                }
                return Err(PolyfillError::api(400, body));
            }
            let reply: Reply = Self::ensure_success(response)
                .await?
                .json()
                .await
                .map_err(|e| {
                    PolyfillError::parse(format!("Invalid heartbeat response: {e}"), None)
                })?;
            if reply.heartbeat_id.trim().is_empty()
                || reply.error_msg.is_some_and(|msg| !msg.is_empty())
            {
                return Err(PolyfillError::parse("Heartbeat was not acknowledged", None));
            }
            return Ok(reply.heartbeat_id);
        }
    }
}
