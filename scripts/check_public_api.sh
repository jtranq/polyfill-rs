#!/usr/bin/env bash
# The other ignored integration tests include authenticated and order-writing paths.
# Keep the public checks isolated and run all of them even if one endpoint fails.
set -euo pipefail

status=0
cargo test --locked --test data_analytics -- --ignored --exact live_data_api || status=1
cargo test --locked --test exchange_versions --test prices_history_integration_tests \
    --no-fail-fast -- --ignored --nocapture --test-threads=1 || status=1
cargo test --locked --test ws_integration_tests -- \
    --ignored --exact test_real_ws_market_book_applier_receives_book_update --nocapture || status=1
exit "$status"
