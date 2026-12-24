//! Share an outstanding metadata read. Completed results are never cached.
use crate::errors::{PolyfillError, Result};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use tokio::sync::OnceCell;

type Lookup<T> = OnceCell<std::result::Result<T, Arc<PolyfillError>>>;

#[derive(Default)]
pub(super) struct InFlight<T> {
    requests: Mutex<HashMap<String, Arc<Lookup<T>>>>,
}

impl<T: Copy> InFlight<T> {
    pub(super) async fn get(
        &self,
        token: &str,
        fetch: impl Future<Output = Result<T>>,
    ) -> Result<T> {
        // Declare the guard first so the caller's Arc is dropped before cleanup,
        // including when a select or timeout cancels the caller.
        let guard = Cleanup { owner: self, token };
        let lookup = {
            let mut requests = self.requests.lock();
            match requests.get(token) {
                Some(pending) if !pending.initialized() => Arc::clone(pending),
                _ => {
                    let pending = Arc::new(OnceCell::new());
                    requests.insert(token.to_owned(), Arc::clone(&pending));
                    pending
                },
            }
        };
        // If the initializer is cancelled another waiter can take over.
        let result = lookup
            .get_or_init(|| async { fetch.await.map_err(Arc::new) })
            .await
            .clone();
        drop(lookup);
        drop(guard);
        result.map_err(lookup_error)
    }
}

struct Cleanup<'a, T> {
    owner: &'a InFlight<T>,
    token: &'a str,
}

impl<T> Drop for Cleanup<'_, T> {
    fn drop(&mut self) {
        let mut requests = self.owner.requests.lock();
        if let Some(lookup) = requests.get(self.token) {
            // The map holds the last reference when every caller has cancelled.
            if lookup.initialized() || Arc::strong_count(lookup) == 1 {
                requests.remove(self.token);
            }
        }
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
    use crate::client::ClobClient;

    #[tokio::test]
    async fn both_lookups_start_before_either_response() {
        // Hold the socket open without answering either request.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = ClobClient::new(&format!("http://{}", listener.local_addr().unwrap()));
        let mut options = Box::pin(client.get_filled_order_options("123", None));
        assert!(futures::poll!(&mut options).is_pending());
        assert!(client.tick_sizes.requests.lock().contains_key("123"));
        assert!(client.risk_flags.requests.lock().contains_key("123"));
        drop(options);
        assert!(client.tick_sizes.requests.lock().is_empty());
        assert!(client.risk_flags.requests.lock().is_empty());
    }

    #[tokio::test]
    async fn waiter_takes_over_when_the_first_caller_cancels() {
        let requests = InFlight::<bool>::default();
        let mut first = Box::pin(requests.get("123", std::future::pending()));
        let mut second = Box::pin(requests.get("123", async { Ok(true) }));
        assert!(futures::poll!(&mut first).is_pending());
        assert!(futures::poll!(&mut second).is_pending());
        assert!(!requests.get("456", async { Ok(false) }).await.unwrap());
        drop(first);
        assert!(second.await.unwrap());
        assert!(requests.requests.lock().is_empty());
    }
}
