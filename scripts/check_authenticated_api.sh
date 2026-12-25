#!/usr/bin/env bash
# Live production reads only. Provide POLYMARKET_ADDRESS (the signer),
# POLYMARKET_API_KEY, POLYMARKET_SECRET and POLYMARKET_PASSPHRASE.
# For non-EOA wallets set POLYMARKET_SIGNATURE_TYPE and POLYMARKET_FUNDER.
# Alternatively set POLYFILL_AUTH_ENV to a local dotenv file containing these
# variables. Only in that file can POLYMARKET_PRIVATE_KEY supply a missing address.
# Never run all ignored tests together. Some other tests submit orders.
set -euo pipefail
POLYFILL_CHECK_AUTH=1 cargo test --locked --test authenticated_reads -- \
    --ignored --exact authenticated_reads
