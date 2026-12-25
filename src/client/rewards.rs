//! Liquidity rewards, account earnings and trades attributed to builders.
use super::*;
use crate::types::{null_as_default, Token};
use alloy_primitives::B256;
use chrono::{DateTime, NaiveDate, Utc};
use std::collections::HashMap;

const BUILDER_KEY: &str = "/auth/builder-api-key";

/// Pass the returned cursor unchanged to fetch another page. LTE= marks the end.
#[derive(Debug, Deserialize)]
pub struct Page<T> {
    pub data: Vec<T>,
    pub next_cursor: String,
    pub count: u64,
    pub limit: u64,
    pub total_count: Option<u64>,
}

#[derive(Debug, Deserialize)]
pub struct RewardConfig {
    #[serde(
        default,
        deserialize_with = "crate::decode::deserializers::optional_number_from_string"
    )]
    pub id: Option<u64>,
    pub asset_address: String,
    pub start_date: NaiveDate,
    pub end_date: NaiveDate,
    pub rate_per_day: Decimal,
    pub total_rewards: Decimal,
    pub total_days: Option<Decimal>,
}

/// The current rewards feed omits the descriptive fields and outcome prices.
#[derive(Debug, Deserialize)]
pub struct MarketRewards {
    pub condition_id: String,
    pub rewards_max_spread: Decimal,
    pub rewards_min_size: Decimal,
    #[serde(default, deserialize_with = "null_as_default")]
    pub rewards_config: Vec<RewardConfig>,
    pub native_daily_rate: Option<Decimal>,
    pub total_daily_rate: Option<Decimal>,
    pub market_id: Option<String>,
    pub event_id: Option<String>,
    pub question: Option<String>,
    pub market_slug: Option<String>,
    pub event_slug: Option<String>,
    pub image: Option<String>,
    pub market_competitiveness: Option<Decimal>,
    pub volume_24hr: Option<Decimal>,
    pub spread: Option<Decimal>,
    #[serde(default, deserialize_with = "null_as_default")]
    pub tokens: Vec<Token>,
}

#[derive(Debug, Deserialize)]
pub struct AssetEarning {
    pub asset_address: String,
    pub earnings: Decimal,
    pub asset_rate: Option<Decimal>,
    pub native_earnings: Option<Decimal>,
    pub sponsored_earnings: Option<Decimal>,
}

/// The daily total is grouped by asset and has no condition ID.
#[derive(Debug, Deserialize)]
pub struct DailyEarning {
    /// The API returns either a calendar date or an ISO timestamp.
    pub date: String,
    pub condition_id: Option<String>,
    pub maker_address: String,
    #[serde(flatten)]
    pub asset: AssetEarning,
}

#[derive(Debug, Deserialize)]
pub struct UserMarketRewards {
    #[serde(flatten)]
    pub market: MarketRewards,
    pub maker_address: String,
    pub earning_percentage: Decimal,
    #[serde(default, deserialize_with = "null_as_default")]
    pub earnings: Vec<AssetEarning>,
}

#[derive(Debug, Default, Serialize)]
pub struct RewardFilters<'a> {
    pub order_by: Option<&'a str>,
    pub position: Option<&'a str>,
    pub no_competition: Option<bool>,
    pub q: Option<&'a str>,
    pub tag_slug: Option<&'a str>,
    pub only_open_orders: Option<bool>,
    pub only_open_positions: Option<bool>,
    pub only_mergeable: Option<bool>,
    pub favorite_markets: Option<bool>,
    pub sponsored: Option<bool>,
    pub page_size: Option<u32>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuilderApiKey {
    pub key: String,
    pub created_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Default, Serialize)]
pub struct BuilderTradeFilters<'a> {
    pub id: Option<&'a str>,
    pub market: Option<&'a str>,
    pub asset_id: Option<&'a str>,
    pub before: Option<u64>,
    pub after: Option<u64>,
}

/// Amounts are returned in the units reported by the builder endpoint.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BuilderTrade {
    pub id: String,
    pub trade_type: String,
    pub taker_order_hash: String,
    pub builder: String,
    pub builder_code: Option<String>,
    pub builder_fee: Option<Decimal>,
    pub market: String,
    pub asset_id: String,
    pub side: Side,
    pub size: Decimal,
    pub size_usdc: Decimal,
    pub price: Decimal,
    pub status: String,
    pub outcome: String,
    pub outcome_index: u32,
    pub owner: String,
    pub maker: String,
    pub transaction_hash: String,
    #[serde(deserialize_with = "crate::decode::deserializers::number_from_string")]
    pub match_time: u64,
    pub bucket_index: u32,
    pub fee: Decimal,
    pub fee_usdc: Decimal,
    #[serde(alias = "err_msg")]
    pub err_msg: Option<String>,
    pub created_at: Option<DateTime<Utc>>,
    pub updated_at: Option<DateTime<Utc>>,
}

async fn read<T: DeserializeOwned>(request: RequestBuilder) -> Result<T> {
    Ok(ClobClient::ensure_success(request.send().await?)
        .await?
        .json()
        .await?)
}

fn page(request: RequestBuilder, cursor: Option<&str>) -> RequestBuilder {
    match cursor {
        Some(cursor) => request.query(&[("next_cursor", cursor)]),
        None => request,
    }
}

impl ClobClient {
    fn rewards_request(&self, method: Method, path: &str) -> Result<RequestBuilder> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("Signer not set"))?;
        let credentials = self
            .api_creds
            .as_ref()
            .ok_or_else(|| PolyfillError::auth("API credentials not set"))?;
        let headers = create_l2_headers::<Value>(signer, credentials, method.as_str(), path, None)?;
        Ok(self.create_request_with_headers(method, path, headers.into_iter()))
    }

    fn earnings_request(&self, path: &str) -> Result<RequestBuilder> {
        Ok(self
            .rewards_request(Method::GET, path)?
            .query(&[("signature_type", self.order_builder()?.get_sig_type())]))
    }

    /// List active reward configurations without requiring account credentials.
    pub async fn current_rewards(&self, cursor: Option<&str>) -> Result<Page<MarketRewards>> {
        let request = self
            .http_client
            .get(format!("{}/rewards/markets/current", self.base_url));
        read(page(request, cursor)).await
    }

    /// Get outcome prices and reward configurations for one condition.
    pub async fn raw_rewards_for_market(
        &self,
        condition_id: &str,
        cursor: Option<&str>,
    ) -> Result<Page<MarketRewards>> {
        let condition = B256::from_str(condition_id)
            .map_err(|_| PolyfillError::validation("Invalid condition ID"))?;
        let request = self
            .http_client
            .get(format!("{}/rewards/markets/{condition:#x}", self.base_url));
        read(page(request, cursor)).await
    }

    /// Get the account's earnings per market and asset on a UTC date.
    pub async fn earnings_for_user_for_day(
        &self,
        date: NaiveDate,
        cursor: Option<&str>,
    ) -> Result<Page<DailyEarning>> {
        let request = self
            .earnings_request("/rewards/user")?
            .query(&[("date", date)]);
        read(page(request, cursor)).await
    }

    /// Get the account's earnings across all markets grouped by asset.
    pub async fn total_earnings_for_user_for_day(
        &self,
        date: NaiveDate,
    ) -> Result<Vec<DailyEarning>> {
        read(
            self.earnings_request("/rewards/user/total")?
                .query(&[("date", date)]),
        )
        .await
    }

    /// Get the account's share of each market's rewards and its configuration.
    pub async fn user_earnings_and_markets_config(
        &self,
        date: NaiveDate,
        filters: &RewardFilters<'_>,
        cursor: Option<&str>,
    ) -> Result<Page<UserMarketRewards>> {
        let request = self
            .earnings_request("/rewards/user/markets")?
            .query(&[("date", date)])
            .query(filters);
        read(page(request, cursor)).await
    }

    /// Return the account's reward percentages keyed by condition ID.
    pub async fn reward_percentages(&self) -> Result<HashMap<String, Decimal>> {
        read(self.earnings_request("/rewards/user/percentages")?).await
    }

    /// Create builder credentials without replacing the trading credentials.
    pub async fn create_builder_api_key(&self) -> Result<ApiCreds> {
        read(self.rewards_request(Method::POST, BUILDER_KEY)?).await
    }

    /// List builder key IDs and their creation and revocation times.
    pub async fn builder_api_keys(&self) -> Result<Vec<BuilderApiKey>> {
        read(self.rewards_request(Method::GET, BUILDER_KEY)?).await
    }

    /// Revoke the authenticated account's builder key.
    pub async fn revoke_builder_api_key(&self) -> Result<()> {
        let response = self
            .rewards_request(Method::DELETE, BUILDER_KEY)?
            .send()
            .await?;
        Self::ensure_success(response).await?;
        Ok(())
    }

    /// Read publicly attributed trades without sending the account's credentials.
    pub async fn builder_trades(
        &self,
        builder_code: B256,
        filters: &BuilderTradeFilters<'_>,
        cursor: Option<&str>,
    ) -> Result<Page<BuilderTrade>> {
        if builder_code == B256::ZERO {
            return Err(PolyfillError::validation(
                "A nonzero builder code is required",
            ));
        }
        let request = self
            .http_client
            .get(format!("{}/builder/trades", self.base_url))
            .query(&[("builder_code", format!("{builder_code:#x}"))])
            .query(filters);
        read(page(request, cursor)).await
    }
}

#[cfg(test)]
mod tests;
