use super::*;

/// Public feed row. The authenticated trade ID and settlement status are private.
#[derive(Debug, Deserialize)]
pub struct PublicTrade {
    pub proxy_wallet: String,
    pub condition_id: String,
    pub token_id: String,
    pub transaction_hash: String,
    pub timestamp: u64,
    pub side: Side,
    pub size: Decimal,
    pub price: Decimal,
    pub outcome: Option<String>,
    pub outcome_index: Option<u32>,
    pub title: Option<String>,
    pub slug: Option<String>,
    pub event_slug: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct Activity {
    pub proxy_wallet: String,
    #[serde(rename = "type")]
    pub activity_type: String,
    pub timestamp: u64,
    pub condition_id: Option<String>,
    pub token_id: Option<String>,
    pub transaction_hash: Option<String>,
    pub size: Option<Decimal>,
    pub usdc_size: Option<Decimal>,
    pub price: Option<Decimal>,
    /// Non-trade rows can have an empty side.
    pub side: Option<String>,
    pub title: Option<String>,
    pub outcome: Option<String>,
    pub outcome_index: Option<u32>,
}

#[derive(Debug, Deserialize)]
pub struct PortfolioValue {
    pub proxy_wallet: String,
    pub value: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct UserStats {
    pub proxy_wallet: String,
    pub trades: u64,
    pub biggest_win: Option<Decimal>,
    pub views: Option<u64>,
    pub join_date: Option<u64>,
    pub all_time_pnl: Option<PnlPoint>,
}

#[derive(Debug, Deserialize)]
pub struct UserVolume {
    /// Traded shares.
    pub volume: Decimal,
    pub volume_usdc: Decimal,
    pub trade_count: u64,
}

#[derive(Debug, Deserialize)]
pub struct PnlSeries {
    pub proxy_wallet: String,
    pub interval: String,
    pub fidelity: String,
    pub source_fidelity: Option<String>,
    pub points: Vec<PnlPoint>,
}

/// Missing economics are unavailable. Zero is a measured value.
#[derive(Debug, Deserialize)]
pub struct PnlPoint {
    pub timestamp: u64,
    pub source_block: u64,
    pub realized_market_pnl: Decimal,
    pub realized_lp_pnl: Decimal,
    pub realized_combo_pnl: Decimal,
    pub realized_pnl: Decimal,
    pub unrealized_pnl: Option<Decimal>,
    pub economic_pnl: Option<Decimal>,
    pub position_pnl: Option<Decimal>,
    pub settled_pnl: Option<Decimal>,
    pub trade_pnl: Option<Decimal>,
    pub maker_rebate: Option<Decimal>,
    pub taker_rebate: Option<Decimal>,
    pub fees_refunded: Option<Decimal>,
    pub fees_paid: Option<Decimal>,
    pub fees: Option<Decimal>,
    pub reward_income: Option<Decimal>,
    pub yield_income: Option<Decimal>,
    pub referral_income: Option<Decimal>,
    pub sponsored_income: Option<Decimal>,
    pub wallet_income: Option<Decimal>,
    pub deposits: Option<Decimal>,
    pub withdrawals: Option<Decimal>,
    pub cashflow_net: Option<Decimal>,
    pub volume: Decimal,
    pub volume_usdc: Decimal,
    pub trade_count: u64,
}

#[derive(Debug, Deserialize)]
pub struct OpenInterest {
    /// `GLOBAL` for the aggregate.
    pub condition_id: String,
    pub value: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct TokenHolders {
    pub token_id: String,
    pub holders: Vec<Holder>,
}

#[derive(Debug, Deserialize)]
pub struct Holder {
    pub proxy_wallet: String,
    pub token_id: String,
    pub amount: Decimal,
    pub outcome_index: u32,
    pub name: Option<String>,
    pub avg_price: Option<Decimal>,
    pub entry_cost_usdc: Option<Decimal>,
    pub current_price: Option<Decimal>,
    pub current_value: Option<Decimal>,
    pub realized_pnl: Option<Decimal>,
    pub unrealized_pnl: Option<Decimal>,
    pub total_pnl: Option<Decimal>,
}

#[derive(Debug, Deserialize)]
pub struct TraderStanding {
    pub rank: u64,
    pub user_id: String,
    pub user_name: Option<String>,
    pub verified: Option<bool>,
    pub pnl: Decimal,
    pub volume: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct UserStanding {
    pub user_id: String,
    pub user_name: Option<String>,
    pub rank_pnl: Option<u64>,
    pub rank_volume: Option<u64>,
    pub pnl: Decimal,
    pub volume: Decimal,
}

#[derive(Debug, Deserialize)]
pub struct BuilderStanding {
    pub rank: u64,
    pub builder_name: String,
    pub builder_code: String,
    pub verified: bool,
    pub volume: Decimal,
    pub active_users: u64,
}

#[derive(Debug, Deserialize)]
pub struct BuilderVolume {
    pub date: String,
    #[serde(flatten)]
    pub builder: BuilderStanding,
}
