//! Public portfolio, activity and market analytics through [`ClobClient::data`].
//! Keep the same filters when resuming with [`PageRequest::next`].
pub use super::public::{Page, Pagination, Position, PositionMetadata};
use super::*;
use alloy_primitives::B256;

mod models;
pub use models::*;

#[derive(Clone, Copy)]
pub struct DataClient<'a>(&'a ClobClient);

#[derive(Debug, Deserialize)]
struct Envelope<T> {
    data: T,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub struct PageRequest<'a> {
    pub limit: u32,
    pub cursor: Option<&'a str>,
}

impl PageRequest<'_> {
    pub fn first(limit: u32) -> Self {
        Self {
            limit,
            cursor: None,
        }
    }

    /// A short page can still have a continuation.
    pub fn next<'a, T>(&self, page: &'a Page<T>) -> Result<Option<PageRequest<'a>>> {
        if !page.pagination.has_more {
            return Ok(None);
        }
        let cursor = page
            .pagination
            .next_cursor
            .as_deref()
            .filter(|s| !s.trim().is_empty() && Some(*s) != self.cursor)
            .ok_or_else(|| PolyfillError::parse("Missing or repeated Data API cursor", None))?;
        Ok(Some(PageRequest {
            limit: self.limit,
            cursor: Some(cursor),
        }))
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub enum Markets<'a> {
    #[default]
    All,
    Conditions(&'a [&'a str]),
    Events(&'a [u64]),
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum PositionStatus {
    Open,
    Closed,
    Redeemable,
    RedeemableLost,
    Mergeable,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SizeUnit {
    Cash,
    Tokens,
}

#[derive(Debug, Default, Serialize)]
pub struct PositionFilters<'a> {
    pub user: Option<&'a str>,
    #[serde(skip)]
    pub markets: Markets<'a>,
    pub status: Option<PositionStatus>,
    pub title: Option<&'a str>,
    pub filter_type: Option<SizeUnit>,
    pub filter_amount: Option<Decimal>,
    pub include_archived: Option<bool>,
    pub sort_by: Option<&'a str>,
    pub sort_direction: Option<&'a str>,
    pub start: Option<u64>,
    pub end: Option<u64>,
}

#[derive(Debug, Default, Serialize)]
pub struct TradeFilters<'a> {
    pub user: Option<&'a str>,
    #[serde(skip)]
    pub markets: Markets<'a>,
    pub side: Option<Side>,
    /// Set to false to include maker rows.
    pub taker_only: Option<bool>,
    pub filter_type: Option<SizeUnit>,
    pub filter_amount: Option<Decimal>,
    /// Unix seconds. The server only applies time bounds to wallet queries.
    pub start: Option<u64>,
    pub end: Option<u64>,
}

#[derive(Debug, Default, Serialize)]
pub struct ActivityFilters<'a> {
    #[serde(skip)]
    pub markets: Markets<'a>,
    #[serde(rename = "type")]
    pub activity_type: Option<&'a str>,
    pub side: Option<Side>,
    pub start: Option<u64>,
    pub end: Option<u64>,
    pub sort_direction: Option<&'a str>,
    pub exclude_deposits_withdrawals: Option<bool>,
}

#[derive(Debug, Default, Serialize)]
pub struct HolderFilters {
    pub min_balance: Option<Decimal>,
    pub include_pnl: Option<bool>,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Period {
    Day,
    Week,
    Month,
    All,
}

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum Ranking {
    Pnl,
    Volume,
}

#[derive(Debug, Default, Serialize)]
pub struct LeaderboardFilters<'a> {
    pub time_period: Option<Period>,
    pub category: Option<&'a str>,
    pub sort_by: Option<Ranking>,
}

fn wallet(user: &str) -> Result<&str> {
    user.parse::<Address>()
        .map_err(|_| PolyfillError::validation("Invalid Data API wallet address"))?;
    Ok(user)
}

fn conditions(ids: &[&str]) -> Result<String> {
    if !(1..=20).contains(&ids.len())
        || ids
            .iter()
            .any(|id| !id.starts_with("0x") || id.parse::<B256>().is_err())
    {
        return Err(PolyfillError::validation(
            "Expected 1 to 20 hex condition IDs",
        ));
    }
    Ok(ids.join(","))
}

fn selected(request: RequestBuilder, markets: Markets<'_>) -> Result<RequestBuilder> {
    Ok(match markets {
        Markets::All => request,
        Markets::Conditions(ids) => request.query(&[("condition", conditions(ids)?)]),
        Markets::Events(ids) => {
            if !(1..=20).contains(&ids.len()) {
                return Err(PolyfillError::validation(
                    "Expected 1 to 20 Gamma event IDs",
                ));
            }
            let value = ids.iter().map(u64::to_string).collect::<Vec<_>>().join(",");
            request.query(&[("event_id", value)])
        },
    })
}

async fn read<T: DeserializeOwned>(request: RequestBuilder) -> Result<T> {
    Ok(ClobClient::public_get::<Envelope<T>>(request).await?.data)
}

impl ClobClient {
    /// Access the public Data API v2 without passing CLOB credentials.
    pub fn data(&self) -> DataClient<'_> {
        DataClient(self)
    }
}

impl DataClient<'_> {
    fn get(&self, path: &str) -> RequestBuilder {
        self.0
            .http_client
            .get(format!("{}/v2/{path}", self.0.data_url))
    }

    fn page(&self, path: &str, page: PageRequest<'_>) -> Result<RequestBuilder> {
        if !(1..=1000).contains(&page.limit) || page.cursor.is_some_and(|s| s.trim().is_empty()) {
            return Err(PolyfillError::validation(
                "Expected a page size of 1 to 1000 and a nonempty cursor when supplied",
            ));
        }
        Ok(self.get(path).query(&page))
    }

    /// Supply a wallet, a single condition, or a wallet with a market filter.
    pub async fn positions(
        &self,
        filters: &PositionFilters<'_>,
        page: PageRequest<'_>,
    ) -> Result<Page<Position>> {
        if let Some(user) = filters.user {
            wallet(user)?;
        } else if !matches!(filters.markets, Markets::Conditions([_]))
            || matches!(
                filters.status,
                Some(PositionStatus::RedeemableLost | PositionStatus::Mergeable)
            )
        {
            return Err(PolyfillError::validation(
                "This position query requires a wallet",
            ));
        }
        ClobClient::public_get(selected(
            self.page("positions", page)?.query(filters),
            filters.markets,
        )?)
        .await
    }

    /// Omit the condition filter with an empty slice to value the entire portfolio.
    pub async fn portfolio_value(&self, user: &str, ids: &[&str]) -> Result<PortfolioValue> {
        let request = self.get("value").query(&[("user", wallet(user)?)]);
        read(if ids.is_empty() {
            request
        } else {
            selected(request, Markets::Conditions(ids))?
        })
        .await
    }

    /// A wallet without profile statistics can have a null result.
    pub async fn user_stats(&self, user: &str) -> Result<Option<UserStats>> {
        read(self.get("user-stats").query(&[("user", wallet(user)?)])).await
    }

    /// Interval and fidelity use the API's duration strings, for example `1w` and `1h`.
    pub async fn user_pnl(&self, user: &str, interval: &str, fidelity: &str) -> Result<PnlSeries> {
        read(self.get("user-pnl").query(&[
            ("user", wallet(user)?),
            ("interval", interval),
            ("fidelity", fidelity),
        ]))
        .await
    }

    /// Inclusive Unix seconds. The API rounds bounds down to UTC days.
    pub async fn user_volume(
        &self,
        user: &str,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Result<UserVolume> {
        read(
            self.get("user-volume")
                .query(&[("user", wallet(user)?)])
                .query(&[("start", start), ("end", end)]),
        )
        .await
    }

    /// Public prints are distinct from the account's authenticated fill history.
    pub async fn trades(
        &self,
        filters: &TradeFilters<'_>,
        page: PageRequest<'_>,
    ) -> Result<Page<PublicTrade>> {
        if let Some(user) = filters.user {
            wallet(user)?;
        } else if filters.start.is_some() || filters.end.is_some() {
            return Err(PolyfillError::validation(
                "Trade time filters require a wallet",
            ));
        }
        ClobClient::public_get(selected(
            self.page("trades", page)?.query(filters),
            filters.markets,
        )?)
        .await
    }

    pub async fn activity(
        &self,
        user: &str,
        filters: &ActivityFilters<'_>,
        page: PageRequest<'_>,
    ) -> Result<Page<Activity>> {
        let request = self
            .page("activity", page)?
            .query(&[("user", wallet(user)?)])
            .query(filters);
        ClobClient::public_get(selected(request, filters.markets)?).await
    }

    /// Per-outcome holders. Including P&L changes the API from net to gross balances.
    pub async fn holders(
        &self,
        ids: &[&str],
        filters: &HolderFilters,
        page: PageRequest<'_>,
    ) -> Result<Page<TokenHolders>> {
        if filters.include_pnl == Some(true) && ids.len() != 1 {
            return Err(PolyfillError::validation(
                "Holder P&L requires exactly one condition",
            ));
        }
        ClobClient::public_get(
            self.page("holders", page)?
                .query(&[("condition", conditions(ids)?)])
                .query(filters),
        )
        .await
    }

    /// An empty slice requests the global figure.
    pub async fn open_interest(&self, ids: &[&str]) -> Result<Vec<OpenInterest>> {
        let request = self.get("oi");
        read(if ids.is_empty() {
            request
        } else {
            selected(request, Markets::Conditions(ids))?
        })
        .await
    }

    pub async fn leaderboard(
        &self,
        filters: &LeaderboardFilters<'_>,
        page: PageRequest<'_>,
    ) -> Result<Page<TraderStanding>> {
        ClobClient::public_get(self.page("leaderboard", page)?.query(filters)).await
    }

    /// A single-wallet query returns a nullable object with two ranks.
    pub async fn user_standing(
        &self,
        user: &str,
        filters: &LeaderboardFilters<'_>,
    ) -> Result<Option<UserStanding>> {
        read(
            self.get("leaderboard")
                .query(&[("user", wallet(user)?)])
                .query(filters),
        )
        .await
    }

    pub async fn builders(
        &self,
        period: Period,
        page: PageRequest<'_>,
    ) -> Result<Page<BuilderStanding>> {
        ClobClient::public_get(
            self.page("builders/leaderboard", page)?
                .query(&[("time_period", period)]),
        )
        .await
    }

    pub async fn builder_volume(&self, interval: Period, limit: u32) -> Result<Vec<BuilderVolume>> {
        if !(1..=90).contains(&limit) {
            return Err(PolyfillError::validation(
                "Expected 1 to 90 builder volume buckets",
            ));
        }
        read(
            self.get("builders/volume")
                .query(&[("interval", interval)])
                .query(&[("limit", limit)]),
        )
        .await
    }
}
