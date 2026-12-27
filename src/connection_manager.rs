//! Connection management for maintaining warm HTTP connections
//!
//! This module provides functionality to keep connections alive and prevent
//! connection drops that cause 200ms+ reconnection overhead.

use crate::http_config::ping;
use reqwest::Client;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

/// Connection keep-alive manager
pub struct ConnectionManager {
    client: Client,
    base_url: String,
    // A snapshot for the synchronous is_running API. The handle owns the worker.
    running: AtomicBool,
    handle: Mutex<Option<JoinHandle<()>>>,
}

impl ConnectionManager {
    /// Create a new connection manager
    pub fn new(client: Client, base_url: String) -> Self {
        Self {
            client,
            base_url,
            running: AtomicBool::new(false),
            handle: Mutex::new(None),
        }
    }

    /// Start the keep-alive background task
    /// Sends periodic lightweight requests to keep the connection warm
    pub async fn start_keepalive(&self, interval: Duration) {
        let mut worker = self.handle.lock().await;
        if worker.as_ref().is_some_and(|task| !task.is_finished()) {
            return;
        }

        let client = self.client.clone();
        let base_url = self.base_url.clone();
        *worker = Some(tokio::spawn(async move {
            loop {
                let _ = ping(&client, &base_url, Duration::from_secs(5)).await;
                tokio::time::sleep(interval).await;
            }
        }));
        self.running.store(true, Ordering::Relaxed);
    }

    /// Stop the keep-alive background task
    pub async fn stop_keepalive(&self) {
        let mut worker = self.handle.lock().await;
        if let Some(task) = worker.take() {
            self.running.store(false, Ordering::Relaxed);
            task.abort();
            // Keep restarts blocked until the previous worker has exited.
            let _ = task.await;
        }
    }

    /// Check if keep-alive is running
    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    /// Send a single keep-alive ping
    pub async fn ping(&self) -> Result<(), reqwest::Error> {
        ping(&self.client, &self.base_url, Duration::from_secs(5)).await
    }
}

impl Drop for ConnectionManager {
    fn drop(&mut self) {
        if let Some(task) = self.handle.get_mut() {
            task.abort();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn test_connection_manager_creation() {
        let client = reqwest::ClientBuilder::new().no_proxy().build().unwrap();
        let manager = ConnectionManager::new(client, "https://clob.polymarket.com".to_string());
        assert!(!manager.is_running());
    }

    async fn local_manager() -> (ConnectionManager, TcpListener) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let client = Client::builder().no_proxy().build().unwrap();
        (ConnectionManager::new(client, url), listener)
    }

    #[tokio::test]
    async fn keepalive_state_changes_only_after_acquiring_the_handle() {
        let (manager, listener) = local_manager().await;
        let interval = Duration::from_secs(30);

        // Force contention without depending on thread scheduling.
        let held = manager.handle.lock().await;
        let mut start = Box::pin(manager.start_keepalive(interval));
        assert!(futures::poll!(&mut start).is_pending());
        assert!(!manager.is_running());
        drop(held);
        start.await;

        // Leave the ping in flight while stopping the worker.
        let _connection = tokio::time::timeout(Duration::from_secs(3), listener.accept())
            .await
            .unwrap()
            .unwrap();
        let held = manager.handle.lock().await;
        let worker = held.as_ref().unwrap().abort_handle();
        let mut stop = Box::pin(manager.stop_keepalive());
        assert!(futures::poll!(&mut stop).is_pending());
        assert!(manager.is_running());
        drop(held);
        stop.await;
        assert!(worker.is_finished());
        assert!(!manager.is_running());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_starts_share_one_worker_and_can_restart_after_stop() {
        use std::sync::Arc;
        use tokio::sync::Barrier;
        use tokio::task::JoinSet;

        const CALLERS: usize = 32;
        let (manager, _listener) = local_manager().await;
        let manager = Arc::new(manager);
        for _ in 0..2 {
            let barrier = Arc::new(Barrier::new(CALLERS));
            let mut calls = JoinSet::new();
            for _ in 0..CALLERS {
                let manager = Arc::clone(&manager);
                let barrier = Arc::clone(&barrier);
                calls.spawn(async move {
                    barrier.wait().await;
                    manager.start_keepalive(Duration::from_secs(30)).await;
                    let worker = manager.handle.lock().await;
                    worker.as_ref().expect("start must publish a worker").id()
                });
            }

            let first = calls.join_next().await.unwrap().unwrap();
            while let Some(result) = calls.join_next().await {
                assert_eq!(result.unwrap(), first);
            }
            assert!(manager.is_running());
            manager.stop_keepalive().await;
            assert!(!manager.is_running());
        }
    }
}
