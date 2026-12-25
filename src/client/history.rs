//! Cursor-based account history. Each request gets its own L2 signature.
use super::*;
use crate::decode::deserializers::{optional_decimal_from_string, optional_number_from_string};
use crate::types::{null_as_default, OpenOrder, OpenOrderParams, TradeParams};
use futures::{stream, Stream, TryStreamExt};
use std::collections::HashSet;

const FIRST: &str = "MA==";
const END: &str = "LTE=";

/// One page from the CLOB. Resume with `next_cursor` until it is `LTE=`.
/// Empty pages can have a continuation.
#[derive(Debug, Deserialize)]
pub struct HistoryPage<T> {
    pub data: Vec<T>,
    pub next_cursor: String,
    pub limit: Option<u64>,
    pub count: Option<u64>,
}

/// One maker's part of a fill. Several makers can match the same taker order.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct MakerOrder {
    pub order_id: String,
    pub owner: Option<String>,
    pub maker_address: Option<String>,
    pub asset_id: String,
    pub outcome: Option<String>,
    pub side: Option<Side>,
    pub matched_amount: Decimal,
    pub price: Decimal,
    #[serde(default, deserialize_with = "optional_decimal_from_string")]
    pub fee_rate_bps: Option<Decimal>,
}

/// An authenticated execution. Settlement updates can share the same trade ID.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct Trade {
    pub id: String,
    pub taker_order_id: Option<String>,
    pub market: String,
    pub asset_id: String,
    pub side: Side,
    pub size: Decimal,
    pub price: Decimal,
    /// Deprecated by the exchange. This is not the fee paid.
    #[serde(default, deserialize_with = "optional_decimal_from_string")]
    pub fee_rate_bps: Option<Decimal>,
    pub status: String,
    #[serde(
        default,
        alias = "matchtime",
        deserialize_with = "optional_number_from_string"
    )]
    pub match_time: Option<u64>,
    /// Unix microseconds, absent for older fills.
    pub match_time_micro: Option<String>,
    #[serde(default, deserialize_with = "optional_number_from_string")]
    pub last_update: Option<u64>,
    pub trader_side: Option<String>,
    pub outcome: Option<String>,
    pub bucket_index: Option<u32>,
    pub owner: Option<String>,
    pub maker_address: Option<String>,
    pub transaction_hash: Option<String>,
    #[serde(alias = "err_msg")]
    pub error_msg: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub maker_orders: Vec<MakerOrder>,
}

#[derive(Clone, Copy)]
enum Query<'a> {
    Orders(Option<&'a OpenOrderParams>),
    Trades(Option<&'a TradeParams>),
}

impl ClobClient {
    async fn history_page<T: DeserializeOwned>(
        &self,
        query: Query<'_>,
        cursor: &str,
    ) -> Result<HistoryPage<T>> {
        let request = match query {
            Query::Orders(p) => {
                if p.is_some_and(|p| {
                    p.asset_id.is_some() && p.market.as_deref().is_none_or(|m| m.trim().is_empty())
                }) {
                    return Err(PolyfillError::validation(
                        "market is required when filtering orders by asset_id",
                    ));
                }
                self.access_request(Method::GET, "/data/orders", None)?
                    .query(&p.map(OpenOrderParams::to_query_params).unwrap_or_default())
            },
            Query::Trades(p) => self
                .access_request(Method::GET, "/data/trades", None)?
                .query(&p.map(TradeParams::to_query_params).unwrap_or_default()),
        };
        if cursor == END {
            return Ok(HistoryPage {
                data: vec![],
                next_cursor: END.into(),
                count: Some(0),
                limit: None,
            });
        }
        let response = request.query(&[("next_cursor", cursor)]).send().await?;
        // reqwest reports both incomplete bodies and invalid JSON as decode errors.
        // Only decode once we know the HTTP transfer completed.
        let body = Self::ensure_success(response)
            .await?
            .bytes()
            .await
            .map_err(|error| {
                if error.is_timeout() {
                    PolyfillError::from(error)
                } else {
                    PolyfillError::network("Reading account history failed", error)
                }
            })?;
        let page: HistoryPage<T> = serde_json::from_slice(&body)?;
        if page.next_cursor.trim().is_empty() || page.next_cursor == cursor {
            return Err(PolyfillError::parse("Invalid history continuation", None));
        }
        Ok(page)
    }

    fn history_stream<'a, T: DeserializeOwned + 'a>(
        &'a self,
        query: Query<'a>,
        cursor: Option<&str>,
    ) -> impl Stream<Item = Result<T>> + 'a {
        let state = (cursor.unwrap_or(FIRST).to_owned(), HashSet::new());
        stream::try_unfold(state, move |(cursor, mut seen)| async move {
            if cursor == END {
                return Ok(None);
            }
            let page = self.history_page::<T>(query, &cursor).await?;
            seen.insert(cursor);
            if seen.contains(&page.next_cursor) {
                return Err(PolyfillError::parse("History cursor cycle", None));
            }
            let rows = stream::iter(page.data.into_iter().map(Ok));
            Ok(Some((rows, (page.next_cursor, seen))))
        })
        .try_flatten()
    }

    /// Get a single page of open orders. Filtering by asset requires a market.
    pub async fn get_orders_page(
        &self,
        params: Option<&OpenOrderParams>,
        next_cursor: Option<&str>,
    ) -> Result<HistoryPage<OpenOrder>> {
        self.history_page(Query::Orders(params), next_cursor.unwrap_or(FIRST))
            .await
    }

    /// Fetch the next page only after consuming the current one.
    pub fn stream_orders<'a>(
        &'a self,
        params: Option<&'a OpenOrderParams>,
        next_cursor: Option<&str>,
    ) -> impl Stream<Item = Result<OpenOrder>> + 'a {
        self.history_stream(Query::Orders(params), next_cursor)
    }

    /// All open orders from the supplied cursor. Omit it to start at the first page.
    pub async fn get_orders(
        &self,
        params: Option<&OpenOrderParams>,
        next_cursor: Option<&str>,
    ) -> Result<Vec<OpenOrder>> {
        self.stream_orders(params, next_cursor).try_collect().await
    }

    /// Get a single page of authenticated trades.
    pub async fn get_trades_page(
        &self,
        params: Option<&TradeParams>,
        next_cursor: Option<&str>,
    ) -> Result<HistoryPage<Trade>> {
        self.history_page(Query::Trades(params), next_cursor.unwrap_or(FIRST))
            .await
    }

    /// Stream trades in server order. Dropping the stream stops pagination.
    pub fn stream_trades<'a>(
        &'a self,
        params: Option<&'a TradeParams>,
        next_cursor: Option<&str>,
    ) -> impl Stream<Item = Result<Trade>> + 'a {
        self.history_stream(Query::Trades(params), next_cursor)
    }

    /// Collect every remaining trade, starting at the requested page.
    pub async fn get_trades_typed(
        &self,
        params: Option<&TradeParams>,
        next_cursor: Option<&str>,
    ) -> Result<Vec<Trade>> {
        self.stream_trades(params, next_cursor).try_collect().await
    }

    /// Preserve all exchange fields for callers that consume raw JSON.
    pub async fn get_trades(
        &self,
        params: Option<&TradeParams>,
        next_cursor: Option<&str>,
    ) -> Result<Vec<Value>> {
        self.history_stream(Query::Trades(params), next_cursor)
            .try_collect()
            .await
    }

    #[cfg(feature = "stream")]
    pub(crate) async fn account_trades(
        &self,
        params: &TradeParams,
    ) -> Result<Vec<crate::types::TradeMessage>> {
        self.history_stream(Query::Trades(Some(params)), None)
            .try_collect()
            .await
    }
}
