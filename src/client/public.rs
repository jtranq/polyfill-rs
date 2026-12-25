//! Read-only Gamma discovery and Data API v2 queries. No L2 credentials are sent.
use super::*;
use crate::types::null_as_default;
use serde::Deserializer;
use std::collections::HashSet;

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GammaMarket {
    pub id: String,
    pub slug: Option<String>,
    pub question: Option<String>,
    pub condition_id: Option<String>,
    pub version: Option<String>,
    pub active: Option<bool>,
    pub closed: Option<bool>,
    pub accepting_orders: Option<bool>,
    pub enable_order_book: Option<bool>,
    pub trading_eligible: Option<bool>,
    pub archived: Option<bool>,
    pub resolution_status: Option<String>,
    pub uma_resolution_status: Option<String>,
    pub end_date: Option<String>,
    pub neg_risk: Option<bool>,
    pub order_price_min_tick_size: Option<Decimal>,
    pub order_min_size: Option<Decimal>,
    #[serde(rename = "volume24hr")]
    pub volume_24hr: Option<Decimal>,
    pub volume_num: Option<Decimal>,
    pub liquidity_num: Option<Decimal>,
    #[serde(default, deserialize_with = "list")]
    pub outcome_prices: Vec<String>,
    #[serde(default, deserialize_with = "list")]
    pub outcomes: Vec<String>,
    #[serde(default, deserialize_with = "list")]
    pub clob_token_ids: Vec<String>,
    #[serde(default, deserialize_with = "list")]
    pub position_ids: Vec<String>,
}

fn list<'de, D: Deserializer<'de>>(d: D) -> std::result::Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum List {
        Encoded(String),
        Items(Vec<String>),
    }
    match Option::<List>::deserialize(d)? {
        None => Ok(vec![]),
        Some(List::Items(v)) => Ok(v),
        Some(List::Encoded(s)) if s.is_empty() => Ok(vec![]),
        Some(List::Encoded(s)) => serde_json::from_str(&s).map_err(serde::de::Error::custom),
    }
}

impl GammaMarket {
    pub fn exchange(&self) -> Result<Exchange> {
        Exchange::from_market_version(self.version.as_deref())
    }

    /// IDs are in outcome order. Never substitute token IDs for missing positions.
    pub fn trading_ids(&self) -> Result<&[String]> {
        let ids = match self.exchange()? {
            Exchange::V2 => &self.clob_token_ids,
            Exchange::V3 => &self.position_ids,
        };
        if ids.is_empty()
            || ids.len() != self.outcomes.len()
            || ids
                .iter()
                .any(|id| id.is_empty() || !id.bytes().all(|b| b.is_ascii_digit()))
            || ids.iter().collect::<HashSet<_>>().len() != ids.len()
        {
            return Err(PolyfillError::validation(
                "Missing or invalid Gamma outcome IDs",
            ));
        }
        Ok(ids)
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GammaEvent {
    pub id: String,
    pub active: Option<bool>,
    pub closed: Option<bool>,
    pub live: Option<bool>,
    pub end_date: Option<String>,
    pub volume: Option<Decimal>,
    pub liquidity: Option<Decimal>,
    #[serde(rename = "volume24hr")]
    pub volume_24hr: Option<Decimal>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub tags: Vec<super::gamma::Tag>,
    pub title: Option<String>,
    pub slug: Option<String>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub markets: Vec<GammaMarket>,
}

#[derive(Debug, Deserialize)]
pub struct SearchResults {
    #[serde(default, deserialize_with = "null_as_default")]
    pub events: Vec<GammaEvent>,
    pub pagination: SearchPagination,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SearchPagination {
    pub has_more: bool,
    pub total_results: u64,
}

#[derive(Debug, Deserialize)]
pub struct Position {
    /// For closed positions this can differ from the queried wallet.
    pub proxy_wallet: Option<String>,
    pub total_size: Option<Decimal>,
    pub entry_cost_usdc: Option<Decimal>,
    pub entry_fees_usdc: Option<Decimal>,
    pub total_cost_usdc: Option<Decimal>,
    pub total_pnl: Option<Decimal>,
    pub percent_pnl: Option<Decimal>,
    pub percent_realized_pnl: Option<Decimal>,
    pub negative_risk: Option<bool>,
    pub archived: Option<bool>,
    pub event_id: Option<String>,
    pub slug: Option<String>,
    pub event_slug: Option<String>,
    pub outcome_index: Option<u32>,
    pub opposite_token_id: Option<String>,
    pub first_entry_at: Option<u64>,
    pub last_event_at: Option<u64>,
    pub token_id: String,
    pub condition_id: String,
    pub title: String,
    pub outcome: String,
    pub current_size: Decimal,
    pub avg_price: Decimal,
    pub current_price: Decimal,
    pub current_value: Decimal,
    pub realized_pnl: Decimal,
    pub unrealized_pnl: Decimal,
    pub status: String,
    pub redeemable: bool,
    pub mergeable: bool,
    pub metadata: PositionMetadata,
}

impl Position {
    /// Select the exchange for this holding without guessing from the decimal ID.
    pub fn exchange(&self) -> Result<Exchange> {
        match (self.metadata.module.as_str(), self.metadata.module_id) {
            ("v1_ctf", 0) => Ok(Exchange::V2),
            ("binary" | "neg_risk" | "combo" | "directional", 1..=4) => Ok(Exchange::V3),
            _ => Err(PolyfillError::validation("Unsupported position metadata")),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct PositionMetadata {
    pub module: String,
    pub module_id: u64,
}

#[derive(Debug, Deserialize)]
pub struct Page<T> {
    pub data: Vec<T>,
    pub pagination: Pagination,
}

#[derive(Debug, Deserialize)]
pub struct Pagination {
    pub has_more: bool,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct PricePoint {
    pub timestamp: u64,
    pub price: serde_json::Number,
    pub resolution_seconds: u64,
}

#[derive(Debug, Clone, Copy)]
pub enum HistoryWindow {
    Interval(PricesHistoryInterval),
    /// Inclusive start and exclusive end in Unix seconds.
    Range {
        start: u64,
        end: u64,
    },
}

impl ClobClient {
    /// Override the two public origins for a proxy or test server.
    pub fn with_public_api_urls(mut self, gamma: &str, data: &str) -> Self {
        self.gamma_url = gamma.trim_end_matches('/').into();
        self.data_url = data.trim_end_matches('/').into();
        self
    }

    pub(super) async fn public_get<T: DeserializeOwned>(
        request: reqwest::RequestBuilder,
    ) -> Result<T> {
        let response = Self::ensure_success(request.send().await?).await?;
        Ok(response.json().await?)
    }

    /// List active markets by 24-hour volume. Pass an offset for the next page.
    pub async fn gamma_markets(&self, limit: u32, offset: u32) -> Result<Vec<GammaMarket>> {
        if limit == 0 {
            return Err(PolyfillError::validation("Market limit must be positive"));
        }
        let req = self
            .http_client
            .get(format!("{}/markets", self.gamma_url))
            .query(&[
                ("active", "true"),
                ("closed", "false"),
                ("order", "volume24hr"),
                ("ascending", "false"),
            ])
            .query(&[("limit", limit), ("offset", offset)]);
        Self::public_get(req).await
    }

    /// Search events and their markets. Page numbers start at one.
    pub async fn search_events(&self, query: &str, page: u32, limit: u32) -> Result<SearchResults> {
        if query.trim().is_empty() || page == 0 || limit == 0 {
            return Err(PolyfillError::validation(
                "Provide a search term, page and limit",
            ));
        }
        let req = self
            .http_client
            .get(format!("{}/public-search", self.gamma_url))
            .query(&[("q", query)])
            .query(&[("page", page), ("limit_per_type", limit)]);
        Self::public_get(req).await
    }

    /// Fetch one page of open positions for the wallet that holds the assets.
    pub async fn get_positions(
        &self,
        user: &str,
        limit: u32,
        cursor: Option<&str>,
    ) -> Result<Page<Position>> {
        self.data()
            .positions(
                &super::data::PositionFilters {
                    user: Some(user),
                    ..Default::default()
                },
                super::data::PageRequest { limit, cursor },
            )
            .await
    }

    fn validate_prices_history_asset_id(asset_id: &str) -> Result<()> {
        if asset_id.is_empty() {
            return Err(PolyfillError::validation(
                "asset_id is required (use the decimal token_id / asset_id)",
            ));
        }

        // Common footgun: passing a condition id (0x...) instead of the decimal asset id.
        if asset_id.starts_with("0x") || asset_id.starts_with("0X") {
            return Err(PolyfillError::validation(
                "`/prices-history` expects a decimal token_id/asset_id, not a hex condition_id",
            ));
        }

        if !asset_id.as_bytes().iter().all(u8::is_ascii_digit) {
            return Err(PolyfillError::validation(
                "asset_id must be a decimal string (token_id / asset_id)",
            ));
        }

        Ok(())
    }

    /// Request one page, including each point's actual resolution in seconds.
    pub async fn price_history_page(
        &self,
        asset_id: &str,
        window: HistoryWindow,
        bucket_seconds: Option<u32>,
        cursor: Option<&str>,
    ) -> Result<Page<PricePoint>> {
        Self::validate_prices_history_asset_id(asset_id)?;
        let req = self
            .http_client
            .get(format!("{}/v2/prices-history", self.data_url))
            .query(&[("token_id", asset_id)])
            .query(&[("cursor", cursor)])
            .query(&[("bucket_seconds", bucket_seconds)]);
        let req = match window {
            HistoryWindow::Interval(interval) => req.query(&[("interval", interval.as_str())]),
            HistoryWindow::Range { start, end } => {
                if start >= end {
                    return Err(PolyfillError::validation("History start must precede end"));
                }
                req.query(&[("start", start), ("end", end)])
            },
        };
        Self::public_get(req).await
    }

    async fn history(
        &self,
        asset_id: &str,
        window: HistoryWindow,
        fidelity: Option<u32>,
    ) -> Result<PricesHistoryResponse> {
        let seconds = fidelity
            .map(|minutes| {
                minutes
                    .checked_mul(60)
                    .filter(|s| (60..=86400).contains(s))
                    .ok_or_else(|| PolyfillError::validation("Fidelity must be 1 to 1440 minutes"))
            })
            .transpose()?;
        let mut history = Vec::new();
        let mut seen = HashSet::new();
        let mut cursor = None;
        loop {
            let page = self
                .price_history_page(asset_id, window, seconds, cursor.as_deref())
                .await?;
            history.extend(
                page.data
                    .into_iter()
                    .map(|p| serde_json::json!({"t":p.timestamp,"p":p.price})),
            );
            if !page.pagination.has_more {
                break;
            }
            cursor = page.pagination.next_cursor;
            if !cursor
                .as_ref()
                .is_some_and(|c| !c.is_empty() && seen.insert(c.clone()))
            {
                return Err(PolyfillError::parse("Invalid price history cursor", None));
            }
        }
        Ok(PricesHistoryResponse { history })
    }

    /// Fetch all pages for an interval. Fidelity is in minutes.
    pub async fn get_prices_history_interval(
        &self,
        asset_id: &str,
        interval: PricesHistoryInterval,
        fidelity: Option<u32>,
    ) -> Result<PricesHistoryResponse> {
        self.history(asset_id, HistoryWindow::Interval(interval), fidelity)
            .await
    }

    /// Fetch all pages for a range of up to 15 days. Times are Unix seconds.
    pub async fn get_prices_history_range(
        &self,
        asset_id: &str,
        start_ts: u64,
        end_ts: u64,
        fidelity: Option<u32>,
    ) -> Result<PricesHistoryResponse> {
        self.history(
            asset_id,
            HistoryWindow::Range {
                start: start_ts,
                end: end_ts,
            },
            fidelity,
        )
        .await
    }
}
