use polyfill_rs::ClobClient;
use std::{sync::Arc, time::Duration};

// Exercise the public future across the crate boundary with Tokio's Send bound.
#[tokio::test]
async fn a_strategy_can_spawn_and_cancel_the_refresh_worker() {
    let client = Arc::new(ClobClient::new("http://127.0.0.1:1"));
    let worker = client.clone();
    let task = tokio::spawn(async move {
        worker
            .run_metadata_refresh(Duration::from_millis(200))
            .await
    });
    tokio::task::yield_now().await;
    assert!(!task.is_finished());
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert_eq!(Arc::strong_count(&client), 1);
}
