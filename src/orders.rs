//! Order creation and signing functionality
//!
//! This module handles the complex process of creating and signing orders
//! for the Polymarket CLOB, including EIP-712 signature generation.

use crate::auth::{
    sign_local_order, sign_poly1271_order_message_with_domain, PreparedOrderDomain,
    SignedOrderMessage,
};
use crate::errors::{PolyfillError, Result};
use crate::types::{
    decimal_to_price_exact, is_price_tick_aligned, CreateOrderOptions, MarketOrderArgs,
    MarketOrderInput, OrderArgs, OrderType, Side, SignedOrderRequest,
};
use alloy_primitives::{keccak256, Address, B256, U256};
use alloy_signer_local::PrivateKeySigner;
use rand::Rng;
use rust_decimal::Decimal;
use rust_decimal::RoundingStrategy::MidpointTowardZero;
use rust_decimal_macros::dec;
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

pub const BYTES32_ZERO: &str = "0x0000000000000000000000000000000000000000000000000000000000000000";

/// The contract used to sign an order. Both exchanges call the asset `tokenId` on the wire.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Exchange {
    /// CTF token orders. The negative risk flag selects the contract.
    #[default]
    V2,
    /// Position orders. A single contract handles all markets on a supported chain.
    V3,
}

impl Exchange {
    /// Translate the market version returned by Gamma or the CLOB.
    /// Legacy markets can omit the version.
    pub fn from_market_version(version: Option<&str>) -> Result<Self> {
        match version {
            None | Some("v1") => Ok(Self::V2),
            Some("v2") => Ok(Self::V3),
            Some(other) => Err(PolyfillError::validation(format!(
                "Unsupported market version {other}"
            ))),
        }
    }

    /// Prepare the EIP-712 domain. Only Exchange V2 requires `neg_risk`.
    pub fn domain(self, chain_id: u64, neg_risk: Option<bool>) -> Result<PreparedOrderDomain> {
        self.cached_domain(chain_id, neg_risk).cloned()
    }

    // The exchange contracts are fixed. Select the domain before reading the
    // cache so clients switching exchanges cannot share the wrong separator.
    fn cached_domain(
        self,
        chain_id: u64,
        neg_risk: Option<bool>,
    ) -> Result<&'static PreparedOrderDomain> {
        use std::sync::OnceLock;
        static V2: OnceLock<PreparedOrderDomain> = OnceLock::new();
        static NEG_RISK: OnceLock<PreparedOrderDomain> = OnceLock::new();
        static V3: OnceLock<PreparedOrderDomain> = OnceLock::new();
        static AMOY: OnceLock<PreparedOrderDomain> = OnceLock::new();

        let (slot, contract, version) = match self {
            Self::V2 => {
                let risk = neg_risk.ok_or_else(|| {
                    PolyfillError::validation("Cannot create order without neg_risk")
                })?;
                let contract = exchange_address_for(chain_id, risk)?;
                (if risk { &NEG_RISK } else { &V2 }, contract, "2")
            },
            Self::V3 => {
                let slot = match chain_id {
                    137 => &V3,
                    80002 => &AMOY,
                    _ => {
                        return Err(PolyfillError::config(format!(
                            "No Exchange V3 contract for chain {chain_id}"
                        )))
                    },
                };
                (
                    slot,
                    alloy_primitives::address!("0xe3333700cA9d93003F00f0F71f8515005F6c00Aa"),
                    "3",
                )
            },
        };
        Ok(slot.get_or_init(|| PreparedOrderDomain::with_version(chain_id, contract, version)))
    }

    pub(crate) fn address(self, chain_id: u64, neg_risk: Option<bool>) -> Result<Address> {
        Ok(self.cached_domain(chain_id, neg_risk)?.contract())
    }
}

/// Signature types for orders
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SigType {
    /// ECDSA EIP712 signatures signed by EOAs
    Eoa = 0,
    /// EIP712 signatures signed by EOAs that own Polymarket Proxy wallets
    PolyProxy = 1,
    /// EIP712 signatures signed by EOAs that own Polymarket Gnosis safes
    PolyGnosisSafe = 2,
    /// EIP-1271 smart contract wallet signatures
    Poly1271 = 3,
}

/// Rounding configuration for different tick sizes
#[derive(Clone, Copy)]
pub struct RoundConfig {
    price: u32,
    size: u32,
}

impl RoundConfig {
    fn round_size(&self, amount: Decimal) -> Result<Decimal> {
        let rounded = amount.trunc_with_scale(self.size);
        if rounded <= Decimal::ZERO {
            return Err(PolyfillError::validation(
                "Order amount must be greater than zero after rounding",
            ));
        }
        Ok(rounded)
    }
}

/// Contract configuration
pub struct ContractConfig {
    pub exchange: String,
    pub collateral: String,
    pub conditional_tokens: String,
}

#[cfg(feature = "native-signing")]
type LocalSigner = alloy_signer_local::Secp256k1Signer;
#[cfg(not(feature = "native-signing"))]
type LocalSigner = PrivateKeySigner;

#[derive(Clone)]
enum OrderSigner {
    Local(Arc<LocalSigner>),
    External(crate::auth::ExternalSigner),
}

// Keep the wire request private until the signature is populated.
pub(crate) struct OrderDraft<'a> {
    builder: &'a OrderBuilder,
    domain: &'static PreparedOrderDomain,
    chain_id: u64,
    message: SignedOrderMessage,
    request: SignedOrderRequest,
}

impl OrderDraft<'_> {
    fn sign_local(mut self) -> Result<SignedOrderRequest> {
        self.request.signature =
            self.builder
                .sign_message(self.message, self.domain, self.chain_id)?;
        Ok(self.request)
    }

    pub(crate) async fn sign(mut self) -> Result<SignedOrderRequest> {
        let OrderSigner::External(signer) = &self.builder.signer else {
            return self.sign_local();
        };
        self.request.signature = crate::auth::sign_external_order(
            signer,
            self.builder.signer_address,
            self.message,
            self.domain,
            self.chain_id,
        )
        .await?;
        Ok(self.request)
    }
}

/// Order builder for creating and signing orders
#[derive(Clone)]
pub struct OrderBuilder {
    signer: OrderSigner,
    signer_address: Address,
    signer_checksum: String,
    sig_type: SigType,
    exchange: Exchange,
    funder: Address,
    funder_checksum: String,
}

/// Signing inputs for one token. Clones share the same invalidation flag.
///
/// Paths prepared by a client share its invalidation state. If you handle your
/// own market updates, call [`Self::invalidate`] when the tick or risk changes.
#[derive(Clone)]
pub struct PreparedOrderPath {
    builder: OrderBuilder,
    chain_id: u64,
    token_id: String,
    token_id_u256: U256,
    tick_size: Decimal,
    pub(crate) invalidated: Arc<AtomicBool>,
    pub(crate) risk_invalidated: Option<Arc<AtomicBool>>,
    round_config: RoundConfig,
    domain: &'static PreparedOrderDomain,
    builder_bytes: B256,
    builder_code: String,
    metadata_bytes: B256,
    metadata: String,
}

const POLYGON_PROXY_FACTORY: &str = "0xaB45c5A4B0c941a2F231C04C3f49182e1A254052";
const POLYGON_SAFE_FACTORY: &str = "0xaacFeEa03eb1561C4e67d661e40682Bd20E3541b";
const PROXY_INIT_CODE_HASH: &str =
    "0xd21df8dc65880a8606f09fe0ce3df9b8869287ab0b058be05aa9e8af6330a00b";
const SAFE_INIT_CODE_HASH: &str =
    "0x2bce2127ff07fb632d16c8347c4ebf501f4841168bed00d9e6ef715ddb6fcecf";

const TOKEN_UNIT_SCALE: Decimal = Decimal::from_parts(1_000_000, 0, 0, false, 0);

/// Get contract configuration for chain
pub fn get_contract_config(chain_id: u64, neg_risk: bool) -> Option<ContractConfig> {
    Some(ContractConfig {
        exchange: exchange_address_for(chain_id, neg_risk)
            .ok()?
            .to_checksum(None),
        collateral: "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB".to_string(),
        conditional_tokens: "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045".to_string(),
    })
}

fn exchange_address_for(chain_id: u64, neg_risk: bool) -> Result<Address> {
    match (chain_id, neg_risk) {
        (137, false) => Ok(alloy_primitives::address!(
            "0xE111180000d2663C0091e4f400237545B87B996B"
        )),
        (137, true) => Ok(alloy_primitives::address!(
            "0xe2222d279d744050d28e00520010520000310F59"
        )),
        _ => Err(PolyfillError::config(
            "No contract found with given chain_id and neg_risk",
        )),
    }
}

fn parse_token_id(token_id: &str) -> Result<U256> {
    U256::from_str_radix(token_id, 10)
        .map_err(|e| PolyfillError::validation(format!("Incorrect tokenId format: {}", e)))
}

fn parse_optional_bytes32(name: &str, value: Option<&str>) -> Result<(B256, String)> {
    if value.is_none() {
        return Ok((B256::ZERO, BYTES32_ZERO.to_owned()));
    }
    let normalized = normalize_optional_bytes32(name, value)?;
    let parsed = B256::from_str(&normalized)
        .map_err(|e| PolyfillError::validation(format!("Invalid {name} bytes32 value: {e}")))?;

    Ok((parsed, normalized))
}

pub fn sig_type_from_u8(signature_type: u8) -> Result<SigType> {
    match signature_type {
        0 => Ok(SigType::Eoa),
        1 => Ok(SigType::PolyProxy),
        2 => Ok(SigType::PolyGnosisSafe),
        3 => Ok(SigType::Poly1271),
        other => Err(PolyfillError::validation(format!(
            "Unsupported signature_type {other}"
        ))),
    }
}

pub fn derive_proxy_wallet(eoa_address: Address, chain_id: u64) -> Result<Address> {
    if chain_id != 137 {
        return Err(PolyfillError::config(
            "Proxy wallet auto-derivation is only configured for Polygon mainnet",
        ));
    }

    let factory = Address::from_str(POLYGON_PROXY_FACTORY)
        .map_err(|e| PolyfillError::config(format!("Invalid proxy factory address: {e}")))?;
    let init_code_hash = B256::from_str(PROXY_INIT_CODE_HASH)
        .map_err(|e| PolyfillError::config(format!("Invalid proxy init code hash: {e}")))?;
    let salt = keccak256(eoa_address);
    Ok(factory.create2(salt, init_code_hash))
}

pub fn derive_safe_wallet(eoa_address: Address, chain_id: u64) -> Result<Address> {
    if chain_id != 137 {
        return Err(PolyfillError::config(
            "Safe wallet auto-derivation is only configured for Polygon mainnet",
        ));
    }

    let factory = Address::from_str(POLYGON_SAFE_FACTORY)
        .map_err(|e| PolyfillError::config(format!("Invalid safe factory address: {e}")))?;
    let init_code_hash = B256::from_str(SAFE_INIT_CODE_HASH)
        .map_err(|e| PolyfillError::config(format!("Invalid safe init code hash: {e}")))?;
    let mut padded = [0_u8; 32];
    padded[12..].copy_from_slice(eoa_address.as_slice());
    let salt = keccak256(padded);
    Ok(factory.create2(salt, init_code_hash))
}

pub fn resolve_funder(
    signer_address: Address,
    chain_id: u64,
    sig_type: SigType,
    funder: Option<Address>,
) -> Result<Option<Address>> {
    match (sig_type, funder) {
        (SigType::Eoa, Some(_)) => Err(PolyfillError::validation(
            "funder cannot be set for EOA signature_type",
        )),
        (SigType::PolyProxy, None) => derive_proxy_wallet(signer_address, chain_id).map(Some),
        (SigType::PolyGnosisSafe, None) => derive_safe_wallet(signer_address, chain_id).map(Some),
        (SigType::Poly1271, None) => Err(PolyfillError::validation(
            "funder is required for Poly1271 signature_type",
        )),
        (_, Some(Address::ZERO)) => Err(PolyfillError::validation("funder cannot be zero address")),
        (_, explicit) => Ok(explicit),
    }
}

/// Generate a random seed for order salt
fn generate_seed() -> u64 {
    let mut rng = rand::thread_rng();
    let y: f64 = rng.gen();
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("Time went backwards")
        .as_secs();
    (timestamp as f64 * y) as u64
}

/// Convert decimal to token units (multiply by 1e6)
fn decimal_to_token_units(amt: Decimal) -> Result<U256> {
    let mut amt = TOKEN_UNIT_SCALE * amt;
    if amt.scale() > 0 {
        amt = amt.round_dp_with_strategy(0, MidpointTowardZero);
    }
    let units: u128 = amt
        .try_into()
        .map_err(|_| PolyfillError::validation(format!("Invalid token amount {amt}")))?;
    Ok(U256::from(units))
}

fn parse_round_config(tick_size: Decimal) -> Result<RoundConfig> {
    let price = match decimal_to_price_exact(tick_size) {
        Ok(1000) => 1,
        Ok(100) => 2,
        Ok(50 | 10) => 3,
        Ok(25 | 1) => 4,
        _ => {
            return Err(PolyfillError::validation(format!(
                "Unsupported tick size {tick_size}"
            )))
        },
    };
    Ok(RoundConfig { price, size: 2 })
}

pub(crate) fn validate_bytes32_hex(field: &str, value: &str) -> Result<()> {
    if value == BYTES32_ZERO {
        return Ok(());
    }

    if !value.starts_with("0x") {
        return Err(PolyfillError::validation(format!(
            "{field} must be a 0x-prefixed 32-byte hex string"
        )));
    }

    if value.len() != 66 {
        return Err(PolyfillError::validation(format!(
            "{field} must be exactly 32 bytes (64 hex chars)"
        )));
    }

    if !value
        .as_bytes()
        .iter()
        .skip(2)
        .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(PolyfillError::validation(format!(
            "{field} must contain only hexadecimal characters"
        )));
    }

    Ok(())
}

fn normalize_optional_bytes32(field: &str, value: Option<&str>) -> Result<String> {
    let value = value.unwrap_or(BYTES32_ZERO);
    validate_bytes32_hex(field, value)?;
    Ok(value.to_string())
}

pub fn adjust_buy_amount_for_fees(
    amount: Decimal,
    price: Decimal,
    user_usdc_balance: Decimal,
    fee_rate: Decimal,
    fee_exponent: u32,
    builder_taker_fee_rate: Decimal,
) -> Result<Decimal> {
    if price <= Decimal::ZERO {
        return Err(PolyfillError::validation(
            "Market buy fee adjustment requires a positive price",
        ));
    }

    let base = price * (Decimal::ONE - price);
    let base_f64: f64 = base
        .try_into()
        .map_err(|_| PolyfillError::validation(format!("Invalid fee base {base}")))?;
    let exp_f64: f64 = Decimal::from(fee_exponent)
        .try_into()
        .map_err(|_| PolyfillError::validation(format!("Invalid fee exponent {fee_exponent}")))?;
    let platform_fee_rate = fee_rate
        * Decimal::try_from(base_f64.powf(exp_f64)).map_err(|_| {
            PolyfillError::validation(format!(
                "Invalid platform fee rate for price {price} and exponent {fee_exponent}"
            ))
        })?;

    let platform_fee = amount / price * platform_fee_rate;
    let total_cost = amount + platform_fee + amount * builder_taker_fee_rate;

    let raw = if user_usdc_balance <= total_cost {
        let divisor = Decimal::ONE + platform_fee_rate / price + builder_taker_fee_rate;
        user_usdc_balance / divisor
    } else {
        amount
    };

    let adjusted = raw.trunc_with_scale(6);
    if adjusted.is_zero() {
        return Err(PolyfillError::validation(format!(
            "user_usdc_balance {user_usdc_balance} too small to cover fees at price {price}; \
             fee-adjusted amount truncated to zero"
        )));
    }

    Ok(adjusted)
}

impl OrderBuilder {
    /// Create a new order builder
    pub fn new(
        signer: PrivateKeySigner,
        sig_type: Option<SigType>,
        funder: Option<Address>,
    ) -> Self {
        Self::from_client_signer(crate::auth::ClientSigner::Local(signer), sig_type, funder)
    }

    pub(crate) fn from_client_signer(
        signer: crate::auth::ClientSigner,
        sig_type: Option<SigType>,
        funder: Option<Address>,
    ) -> Self {
        let sig_type = sig_type.unwrap_or(SigType::Eoa);
        let signer_address = signer.address();
        let signer = match signer {
            crate::auth::ClientSigner::Local(local) => {
                #[cfg(feature = "native-signing")]
                let local = local.into_secp256k1();
                OrderSigner::Local(Arc::new(local))
            },
            crate::auth::ClientSigner::External(remote) => OrderSigner::External(remote),
        };
        let signer_checksum = signer_address.to_checksum(None);
        let funder = funder.unwrap_or(signer_address);
        let funder_checksum = funder.to_checksum(None);

        OrderBuilder {
            signer,
            signer_address,
            signer_checksum,
            sig_type,
            exchange: Exchange::V2,
            funder,
            funder_checksum,
        }
    }

    /// Select the signing contract. On V3 use position IDs in the `token_id` fields.
    #[must_use]
    pub fn with_exchange(mut self, exchange: Exchange) -> Self {
        self.exchange = exchange;
        self
    }

    pub fn exchange(&self) -> Exchange {
        self.exchange
    }

    /// Get signature type as u8
    pub fn get_sig_type(&self) -> u8 {
        self.sig_type as u8
    }

    /// Prepare reusable order-path state for one market/token.
    ///
    /// This caches tick-size rounding, exchange address parsing, token ID parsing, normalized
    /// bytes32 fields, and the EIP-712 domain. Use this for latency-sensitive repeated order
    /// creation on the same token.
    pub fn prepare_order_path(
        &self,
        chain_id: u64,
        token_id: impl Into<String>,
        tick_size: Decimal,
        neg_risk: bool,
        builder_code: Option<&str>,
        metadata: Option<&str>,
    ) -> Result<PreparedOrderPath> {
        let token_id = token_id.into();
        let token_id_u256 = parse_token_id(&token_id)?;
        let round_config = parse_round_config(tick_size)?;
        let domain = self.exchange.cached_domain(chain_id, Some(neg_risk))?;
        let (builder_bytes, builder_code) = parse_optional_bytes32("builder_code", builder_code)?;
        let (metadata_bytes, metadata) = parse_optional_bytes32("metadata", metadata)?;

        Ok(PreparedOrderPath {
            builder: self.clone(),
            chain_id,
            token_id,
            token_id_u256,
            tick_size,
            invalidated: Arc::new(AtomicBool::new(false)),
            risk_invalidated: None,
            round_config,
            domain,
            builder_bytes,
            builder_code,
            metadata_bytes,
            metadata,
        })
    }

    /// The validated price and rounded size multiply to at most six decimal places.
    fn get_order_amounts(
        &self,
        side: Side,
        size: Decimal,
        price: Decimal,
        round_config: &RoundConfig,
    ) -> Result<(U256, U256)> {
        let size = round_config.round_size(size)?;
        let shares = decimal_to_token_units(size)?;
        let cost = decimal_to_token_units(size * price)?;
        Ok(match side {
            Side::BUY => (cost, shares),
            Side::SELL => (shares, cost),
        })
    }

    fn get_market_order_amounts(
        &self,
        side: Side,
        amount: Decimal,
        price: Decimal,
        round_config: &RoundConfig,
        min_order_size: Decimal,
    ) -> Result<(U256, U256)> {
        let maker = round_config.round_size(amount)?;
        let (taker, shares) = match side {
            Side::BUY => {
                let shares =
                    (maker / price).trunc_with_scale(round_config.price + round_config.size);
                // Rounding shares down must keep maker / shares below the next
                // possible ask, even at the finest tick of 0.0001.
                if maker >= shares * (price + dec!(0.0001)) {
                    return Err(PolyfillError::validation(
                        "Rounded market buy would exceed the price bound",
                    ));
                }
                (shares, shares)
            },
            Side::SELL => (maker * price, maker),
        };
        if shares < min_order_size {
            return Err(PolyfillError::validation(format!(
                "Rounded size {shares} is below min_order_size {min_order_size}"
            )));
        }
        Ok((
            decimal_to_token_units(maker)?,
            decimal_to_token_units(taker)?,
        ))
    }

    /// Calculate market price from REST order book levels in worst-first order.
    /// Bids must be ascending and asks descending.
    pub fn calculate_market_price(
        &self,
        positions: &[crate::types::BookLevel],
        amount_to_match: Decimal,
        side: Side,
        order_type: OrderType,
    ) -> Result<Decimal> {
        Self::price_from_best(
            positions.iter().rev().map(|l| (l.price, l.size)),
            amount_to_match,
            side.into(),
            order_type,
        )
    }

    pub(crate) fn price_from_best(
        levels: impl Iterator<Item = (Decimal, Decimal)>,
        amount_to_match: Decimal,
        unit: crate::types::MarketAmountUnit,
        order_type: OrderType,
    ) -> Result<Decimal> {
        let mut sum = Decimal::ZERO;
        let mut last_price = None;

        for (price, size) in levels {
            sum += match unit {
                crate::types::MarketAmountUnit::Collateral => size * price,
                crate::types::MarketAmountUnit::Shares => size,
            };
            last_price = Some(price);
            if sum >= amount_to_match {
                return Ok(price);
            }
        }

        match (order_type, last_price) {
            (OrderType::FAK, Some(price)) => Ok(price),
            _ => Err(PolyfillError::order(
                format!(
                    "Not enough liquidity to create market order with amount {}",
                    amount_to_match
                ),
                crate::errors::OrderErrorKind::InsufficientBalance,
            )),
        }
    }

    /// Build a market order at a supplied price. Buys spend collateral by
    /// default. Pass [`MarketOrderArgs::in_shares`] to buy a share quantity.
    pub fn create_market_order<'a>(
        &self,
        chain_id: u64,
        order_args: impl Into<MarketOrderInput<'a>>,
        price: Decimal,
        options: &CreateOrderOptions,
    ) -> Result<SignedOrderRequest> {
        self.create_market_order_with_min_size(chain_id, order_args, price, options, Decimal::ZERO)?
            .sign_local()
    }

    pub(crate) fn create_market_order_with_min_size<'a>(
        &self,
        chain_id: u64,
        order_args: impl Into<MarketOrderInput<'a>>,
        price: Decimal,
        options: &CreateOrderOptions,
        min_order_size: Decimal,
    ) -> Result<OrderDraft<'_>> {
        let request = order_args.into();
        let order_args = request.validated_args()?;
        let tick_size = options
            .tick_size
            .ok_or_else(|| PolyfillError::validation("Cannot create order without tick size"))?;
        let round_config = parse_round_config(tick_size)?;

        validate_price(price, tick_size)?;
        validate_price_limit(order_args, price)?;
        let (maker_amount, taker_amount) = if request.unit == crate::types::MarketAmountUnit::Shares
            && order_args.side == Side::BUY
        {
            if order_args.amount < min_order_size {
                return Err(PolyfillError::validation(
                    "Share size is below min_order_size",
                ));
            }
            self.get_order_amounts(Side::BUY, order_args.amount, price, &round_config)?
        } else {
            self.get_market_order_amounts(
                order_args.side,
                order_args.amount,
                price,
                &round_config,
                min_order_size,
            )?
        };

        self.order_draft(
            order_args.token_id.clone(),
            order_args.side,
            chain_id,
            options.neg_risk,
            maker_amount,
            taker_amount,
            0,
            order_args.builder_code.as_deref(),
            order_args.metadata.as_deref(),
        )
    }

    /// Create a regular order
    pub fn create_order(
        &self,
        chain_id: u64,
        order_args: &OrderArgs,
        options: &CreateOrderOptions,
    ) -> Result<SignedOrderRequest> {
        self.limit_draft(chain_id, order_args, options, None)?
            .sign_local()
    }

    pub(crate) fn limit_draft(
        &self,
        chain_id: u64,
        order_args: &OrderArgs,
        options: &CreateOrderOptions,
        default_builder: Option<&str>,
    ) -> Result<OrderDraft<'_>> {
        let tick_size = options
            .tick_size
            .ok_or_else(|| PolyfillError::validation("Cannot create order without tick size"))?;
        let round_config = parse_round_config(tick_size)?;

        validate_price(order_args.price, tick_size)?;
        let (maker_amount, taker_amount) = self.get_order_amounts(
            order_args.side,
            order_args.size,
            order_args.price,
            &round_config,
        )?;

        self.order_draft(
            order_args.token_id.clone(),
            order_args.side,
            chain_id,
            options.neg_risk,
            maker_amount,
            taker_amount,
            order_args.expiration.unwrap_or(0),
            order_args.builder_code.as_deref().or(default_builder),
            order_args.metadata.as_deref(),
        )
    }

    /// Build the order and its exact signing inputs
    #[allow(clippy::too_many_arguments)]
    fn order_draft(
        &self,
        token_id: String,
        side: Side,
        chain_id: u64,
        neg_risk: Option<bool>,
        maker_amount: U256,
        taker_amount: U256,
        expiration: u64,
        builder_code: Option<&str>,
        metadata: Option<&str>,
    ) -> Result<OrderDraft<'_>> {
        let seed = generate_seed();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis();

        let u256_token_id = parse_token_id(&token_id)?;
        let (builder_bytes, builder) = parse_optional_bytes32("builder_code", builder_code)?;
        let (metadata_bytes, metadata) = parse_optional_bytes32("metadata", metadata)?;

        let signer_address = self.order_signer_address();
        let signer_checksum = self.order_signer_checksum();
        let order = SignedOrderMessage {
            salt: U256::from(seed),
            maker: self.funder,
            signer: signer_address,
            token_id: u256_token_id,
            maker_amount,
            taker_amount,
            side: side as u8,
            signature_type: self.sig_type as u8,
            timestamp: U256::from(timestamp),
            metadata: metadata_bytes,
            builder: builder_bytes,
        };

        let domain = self.exchange.cached_domain(chain_id, neg_risk)?;
        Ok(OrderDraft {
            builder: self,
            domain,
            chain_id,
            message: order,
            request: SignedOrderRequest {
                salt: seed,
                maker: self.funder_checksum.clone(),
                signer: signer_checksum,
                token_id,
                maker_amount: maker_amount.to_string(),
                taker_amount: taker_amount.to_string(),
                expiration: expiration.to_string(),
                side: side.as_str().to_string(),
                signature_type: self.sig_type as u8,
                timestamp: timestamp.to_string(),
                metadata,
                builder,
                signature: String::new(),
            },
        })
    }
}

impl OrderBuilder {
    pub(crate) fn is_external(&self) -> bool {
        matches!(self.signer, OrderSigner::External(_))
    }

    fn sign_message(
        &self,
        order: SignedOrderMessage,
        domain: &PreparedOrderDomain,
        chain_id: u64,
    ) -> Result<String> {
        let OrderSigner::Local(signer) = &self.signer else {
            return Err(PolyfillError::auth(
                "External signers require the async order methods",
            ));
        };
        match self.sig_type {
            SigType::Poly1271 => sign_poly1271_order_message_with_domain(
                signer.as_ref(),
                order,
                domain,
                self.funder,
                chain_id,
            ),
            _ => sign_local_order(signer.as_ref(), order, domain),
        }
    }

    fn order_signer_address(&self) -> Address {
        match self.sig_type {
            SigType::Poly1271 => self.funder,
            _ => self.signer_address,
        }
    }

    fn order_signer_checksum(&self) -> String {
        match self.sig_type {
            SigType::Poly1271 => self.funder_checksum.clone(),
            _ => self.signer_checksum.clone(),
        }
    }
}

pub(crate) fn validate_price(price: Decimal, tick_size: Decimal) -> Result<()> {
    if tick_size <= Decimal::ZERO || price < tick_size || price > Decimal::ONE - tick_size {
        return Err(PolyfillError::validation(
            "Price is not in range of tick_size",
        ));
    }
    if !is_price_tick_aligned(price, tick_size) {
        return Err(PolyfillError::validation(format!(
            "Price {price} is not a multiple of tick size {tick_size}"
        )));
    }
    Ok(())
}

impl<'a> MarketOrderInput<'a> {
    pub(crate) fn validated_args(self) -> Result<&'a MarketOrderArgs> {
        let order_args = self.args;
        if self.unit == crate::types::MarketAmountUnit::Shares && order_args.side == Side::BUY {
            if order_args.user_usdc_balance.is_some() {
                return Err(PolyfillError::validation(
                    "A share buy cannot also specify user_usdc_balance",
                ));
            }
            if order_args.amount <= Decimal::ZERO || order_args.amount.normalize().scale() > 2 {
                return Err(PolyfillError::validation(
                    "Share size must be positive with at most two decimal places",
                ));
            }
        }
        if !matches!(order_args.order_type, OrderType::FOK | OrderType::FAK) {
            return Err(PolyfillError::validation(
                "Market orders only support FOK and FAK order types",
            ));
        }
        Ok(order_args)
    }
}

pub(crate) fn validate_price_limit(args: &MarketOrderArgs, price: Decimal) -> Result<()> {
    if let Some(limit) = args.price_limit {
        let within_limit = match args.side {
            Side::BUY => price <= limit,
            Side::SELL => price >= limit,
        };
        if !within_limit {
            return Err(PolyfillError::validation(format!(
                "Calculated market price {price} violates price_limit {limit}"
            )));
        }
    }
    Ok(())
}

impl PreparedOrderPath {
    /// The asset ID to match against tick size change events.
    pub fn token_id(&self) -> &str {
        &self.token_id
    }

    /// Prevent new orders through all paths sharing this metadata.
    /// Orders already being signed or submitted are unaffected.
    pub fn invalidate(&self) {
        self.invalidated.store(true, Ordering::Release);
        if let Some(risk) = &self.risk_invalidated {
            risk.store(true, Ordering::Release);
        }
    }

    fn validate(&self, price: Decimal) -> Result<()> {
        if self.invalidated.load(Ordering::Acquire)
            || self
                .risk_invalidated
                .as_ref()
                .is_some_and(|risk| risk.load(Ordering::Acquire))
        {
            return Err(PolyfillError::validation(
                "Prepared order path has been invalidated",
            ));
        }
        validate_price(price, self.tick_size)
    }

    pub(crate) fn matches_builder(&self, chain_id: u64, builder: &OrderBuilder) -> bool {
        self.chain_id == chain_id
            && self.builder.exchange == builder.exchange
            && self.builder.signer_address == builder.signer_address
            && self.builder.funder == builder.funder
            && self.builder.sig_type == builder.sig_type
    }

    /// Create and sign a limit order using the cached market/token context.
    pub fn create_limit_order(
        &self,
        side: Side,
        price: Decimal,
        size: Decimal,
        expiration: Option<u64>,
    ) -> Result<SignedOrderRequest> {
        self.limit_draft(side, price, size, expiration)?
            .sign_local()
    }

    /// Sign with the configured local or asynchronous Alloy signer.
    /// A change to the prepared rules during signing invalidates the result.
    pub async fn create_limit_order_async(
        &self,
        side: Side,
        price: Decimal,
        size: Decimal,
        expiration: Option<u64>,
    ) -> Result<SignedOrderRequest> {
        let signed = self
            .limit_draft(side, price, size, expiration)?
            .sign()
            .await?;
        self.validate(price)?;
        Ok(signed)
    }

    fn limit_draft(
        &self,
        side: Side,
        price: Decimal,
        size: Decimal,
        expiration: Option<u64>,
    ) -> Result<OrderDraft<'_>> {
        self.validate(price)?;
        let (maker_amount, taker_amount) =
            self.builder
                .get_order_amounts(side, size, price, &self.round_config)?;

        self.order_draft(side, maker_amount, taker_amount, expiration.unwrap_or(0))
    }

    /// Create and sign a market order using the cached market/token context.
    /// The price must be a multiple of the prepared tick. The caller is responsible
    /// for checking liquidity and the minimum share count against a current book.
    pub fn create_market_order(
        &self,
        side: Side,
        amount: Decimal,
        price: Decimal,
        order_type: OrderType,
    ) -> Result<SignedOrderRequest> {
        self.market_draft(side, amount, price, order_type)?
            .sign_local()
    }

    /// Sign with the configured local or asynchronous Alloy signer.
    /// A change to the prepared rules during signing invalidates the result.
    pub async fn create_market_order_async(
        &self,
        side: Side,
        amount: Decimal,
        price: Decimal,
        order_type: OrderType,
    ) -> Result<SignedOrderRequest> {
        let signed = self
            .market_draft(side, amount, price, order_type)?
            .sign()
            .await?;
        self.validate(price)?;
        Ok(signed)
    }

    fn market_draft(
        &self,
        side: Side,
        amount: Decimal,
        price: Decimal,
        order_type: OrderType,
    ) -> Result<OrderDraft<'_>> {
        if !matches!(order_type, OrderType::FOK | OrderType::FAK) {
            return Err(PolyfillError::validation(
                "Market orders only support FOK and FAK order types",
            ));
        }

        self.validate(price)?;
        let (maker_amount, taker_amount) = self.builder.get_market_order_amounts(
            side,
            amount,
            price,
            &self.round_config,
            Decimal::ZERO,
        )?;

        self.order_draft(side, maker_amount, taker_amount, 0)
    }

    fn order_draft(
        &self,
        side: Side,
        maker_amount: U256,
        taker_amount: U256,
        expiration: u64,
    ) -> Result<OrderDraft<'_>> {
        let seed = generate_seed();
        let timestamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("Time went backwards")
            .as_millis();

        let signer_address = self.builder.order_signer_address();
        let signer_checksum = self.builder.order_signer_checksum();
        let order = SignedOrderMessage {
            salt: U256::from(seed),
            maker: self.builder.funder,
            signer: signer_address,
            token_id: self.token_id_u256,
            maker_amount,
            taker_amount,
            side: side as u8,
            signature_type: self.builder.sig_type as u8,
            timestamp: U256::from(timestamp),
            metadata: self.metadata_bytes,
            builder: self.builder_bytes,
        };

        Ok(OrderDraft {
            builder: &self.builder,
            domain: self.domain,
            chain_id: self.chain_id,
            message: order,
            request: SignedOrderRequest {
                salt: seed,
                maker: self.builder.funder_checksum.clone(),
                signer: signer_checksum,
                token_id: self.token_id.clone(),
                maker_amount: maker_amount.to_string(),
                taker_amount: taker_amount.to_string(),
                expiration: expiration.to_string(),
                side: side.as_str().to_string(),
                signature_type: self.builder.sig_type as u8,
                timestamp: timestamp.to_string(),
                metadata: self.metadata.clone(),
                builder: self.builder_code.clone(),
                signature: String::new(),
            },
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_signer_local::PrivateKeySigner;
    use serde_json::Value;

    fn test_builder() -> OrderBuilder {
        let signer: PrivateKeySigner =
            "0x1234567890123456789012345678901234567890123456789012345678901234"
                .parse()
                .expect("valid private key");
        OrderBuilder::new(signer, None, None)
    }

    #[test]
    fn v3_signatures_match_official_sdk() {
        // polymarket_client_sdk_v2 0.10.0, position_id, buy 5 at 0.20.
        // Set salt and timestamp on the built payload before calling Client::sign.
        let signer: PrivateKeySigner = "22".repeat(32).parse().unwrap();
        let wallet = alloy_primitives::address!("0x000000000000000000000000000000000000d077");
        const POLYGON_EOA: &str = concat!(
            "0x9af9862852d3e0cfb1dd40661cd8b2557e0291afedd03e18fce539ca30d0341e",
            "79b35c05f050c60ffd0f6f7a363700d4dc27cd8c43d81ba6e63c03fa84ddea0f",
            "1b",
        );
        const AMOY_EOA: &str = concat!(
            "0xa3d09030382b223f3e963270e4bb8146eed1f040b621095e9b43ba92033807df",
            "6725d8e89359650860dc889558c72e01bb74b4e018d5bff280939366bf62c749",
            "1b",
        );
        const POLYGON_POLY1271: &str = concat!(
            "0xfd3a8310c82dfa3639b3e54ada7efbcf03fd01fbcdc35d4998426ba477995c9d",
            "5b7f6672de0acf9944cebd6c21509d4b07875d129f8371612c2a16e474acc6a8",
            "1c466c63910185bbd55e8679264200c4e0abdcbb0c6264eb3d41d13326022e09",
            "5b6814859c22020105275eba8b46528be2edd6078dea415bec6d90f2076b0c8a",
            "c64f726465722875696e743235362073616c742c61646472657373206d616b65",
            "722c61646472657373207369676e65722c75696e7432353620746f6b656e4964",
            "2c75696e74323536206d616b6572416d6f756e742c75696e743235362074616b",
            "6572416d6f756e742c75696e743820736964652c75696e7438207369676e6174",
            "757265547970652c75696e743235362074696d657374616d702c627974657333",
            "32206d657461646174612c62797465733332206275696c6465722900ba",
        );
        for (chain, kind, expected) in [
            (137, SigType::Eoa, POLYGON_EOA),
            (80002, SigType::Eoa, AMOY_EOA),
            (137, SigType::Poly1271, POLYGON_POLY1271),
        ] {
            let funder = (kind == SigType::Poly1271).then_some(wallet);
            let builder =
                OrderBuilder::new(signer.clone(), Some(kind), funder).with_exchange(Exchange::V3);
            let path = builder.prepare_order_path(chain,
                "100000000000000000000000000000000000000000000000000000000000000000000000000000",
                dec!(0.01), true, None, None).unwrap();
            let order = SignedOrderMessage {
                salt: U256::from(12345),
                maker: builder.funder,
                signer: builder.order_signer_address(),
                token_id: path.token_id_u256,
                maker_amount: U256::from(1_000_000),
                taker_amount: U256::from(5_000_000),
                side: Side::BUY as u8,
                signature_type: kind as u8,
                timestamp: U256::from(1_716_000_000_000_u64),
                metadata: B256::ZERO,
                builder: B256::ZERO,
            };
            assert_eq!(
                builder.sign_message(order, path.domain, chain).unwrap(),
                expected
            );
        }
        assert!(Exchange::V3.domain(1, None).is_err());
        assert!(Exchange::V2.domain(137, None).is_err());
    }

    #[test]
    fn test_decimal_to_token_units() {
        let result = decimal_to_token_units(Decimal::from_str("1.5").unwrap()).unwrap();
        assert_eq!(result, U256::from(1_500_000));
    }

    #[test]
    fn test_generate_seed() {
        let seed1 = generate_seed();
        let seed2 = generate_seed();
        assert_ne!(seed1, seed2);
    }

    #[test]
    fn test_decimal_to_token_units_edge_cases() {
        // Test zero
        let result = decimal_to_token_units(Decimal::ZERO).unwrap();
        assert_eq!(result, U256::ZERO);

        // Test small decimal
        let result = decimal_to_token_units(Decimal::from_str("0.000001").unwrap()).unwrap();
        assert_eq!(result, U256::from(1));

        // Test large number
        let result = decimal_to_token_units(Decimal::from_str("1000.0").unwrap()).unwrap();
        assert_eq!(result, U256::from(1_000_000_000));
    }

    #[test]
    fn test_decimal_to_token_units_supports_amounts_above_u32() {
        let result = decimal_to_token_units(Decimal::from_str("5000").unwrap()).unwrap();
        assert_eq!(result, U256::from(5_000_000_000_u64));
    }

    #[test]
    fn test_decimal_to_token_units_rejects_negative_amounts() {
        let result = decimal_to_token_units(Decimal::from_str("-1").unwrap());
        assert!(matches!(result, Err(PolyfillError::Validation { .. })));
    }

    #[test]
    fn test_parse_round_config_accepts_exact_supported_tick_sizes() {
        let config = parse_round_config(Decimal::from_str("0.1").unwrap()).unwrap();
        assert_eq!(config.price, 1);

        let config = parse_round_config(Decimal::from_str("0.0100").unwrap()).unwrap();
        assert_eq!(config.price, 2);

        let config = parse_round_config(Decimal::from_str("0.001").unwrap()).unwrap();
        assert_eq!(config.price, 3);

        let config = parse_round_config(Decimal::from_str("0.00010").unwrap()).unwrap();
        assert_eq!(config.price, 4);
    }

    #[test]
    fn test_parse_round_config_rejects_fractional_or_unsupported_tick_sizes() {
        for tick_size in ["0.00005", "0.00009", "0.00011", "0.0002", "0", "-0.01"] {
            let result = parse_round_config(Decimal::from_str(tick_size).unwrap());
            assert!(matches!(result, Err(PolyfillError::Validation { .. })));
        }
    }

    #[test]
    fn test_get_contract_config() {
        // Test Polygon mainnet
        let config = get_contract_config(137, false).expect("polygon config");
        assert_eq!(
            config.exchange,
            "0xE111180000d2663C0091e4f400237545B87B996B"
        );
        assert_eq!(
            config.collateral,
            "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
        );
        assert_eq!(
            config.conditional_tokens,
            "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
        );

        // Test with neg risk
        let config_neg = get_contract_config(137, true).expect("neg risk polygon config");
        assert_eq!(
            config_neg.exchange,
            "0xe2222d279d744050d28e00520010520000310F59"
        );
        assert_eq!(
            config_neg.collateral,
            "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
        );

        // Test unsupported chain
        let config_unsupported = get_contract_config(999, false);
        assert!(config_unsupported.is_none());
    }

    #[test]
    fn test_signature_type_from_u8() {
        assert_eq!(sig_type_from_u8(0).unwrap(), SigType::Eoa);
        assert_eq!(sig_type_from_u8(1).unwrap(), SigType::PolyProxy);
        assert_eq!(sig_type_from_u8(2).unwrap(), SigType::PolyGnosisSafe);
        assert_eq!(sig_type_from_u8(3).unwrap(), SigType::Poly1271);
        assert!(sig_type_from_u8(4).is_err());
    }

    #[test]
    fn test_derive_polygon_funder_addresses() {
        let eoa = Address::from_str("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266").unwrap();
        assert_eq!(
            derive_safe_wallet(eoa, 137).unwrap(),
            Address::from_str("0xd93b25Cb943D14d0d34FBAf01fc93a0F8b5f6e47").unwrap()
        );
        assert_eq!(
            derive_proxy_wallet(eoa, 137).unwrap(),
            Address::from_str("0x365f0cA36ae1F641E02Fe3b7743673DA42A13a70").unwrap()
        );
    }

    #[test]
    fn test_normalize_optional_bytes32_defaults_to_zero() {
        assert_eq!(
            normalize_optional_bytes32("builder_code", None).unwrap(),
            BYTES32_ZERO
        );
    }

    #[test]
    fn test_normalize_optional_bytes32_rejects_invalid_hex() {
        let err = normalize_optional_bytes32("metadata", Some("deadbeef")).unwrap_err();
        assert!(matches!(err, PolyfillError::Validation { .. }));
    }

    #[test]
    fn test_create_order_serializes_v2_fields_without_legacy_fields() {
        let builder = test_builder();
        let order = builder
            .create_order(
                137,
                &OrderArgs {
                    token_id: "123456".to_string(),
                    price: Decimal::from_str("0.45").unwrap(),
                    size: Decimal::from_str("12.34").unwrap(),
                    side: Side::BUY,
                    expiration: Some(1_900_000_000),
                    builder_code: Some(BYTES32_ZERO.to_string()),
                    metadata: None,
                },
                &CreateOrderOptions {
                    tick_size: Some(Decimal::from_str("0.01").unwrap()),
                    neg_risk: Some(false),
                },
            )
            .unwrap();

        let serialized = serde_json::to_value(&order).unwrap();
        let object = serialized.as_object().unwrap();
        assert!(object.contains_key("timestamp"));
        assert!(object.contains_key("metadata"));
        assert!(object.contains_key("builder"));
        assert!(object.contains_key("expiration"));
        assert!(!object.contains_key("taker"));
        assert!(!object.contains_key("nonce"));
        assert!(!object.contains_key("feeRateBps"));
        assert_eq!(order.builder, BYTES32_ZERO);
        assert_eq!(order.metadata, BYTES32_ZERO);
    }

    #[cfg(feature = "native-signing")]
    #[test]
    fn native_orders_match_portable_signatures() {
        let portable: PrivateKeySigner = "22".repeat(32).parse().unwrap();
        let wallet = alloy_primitives::address!("0x000000000000000000000000000000000000d077");
        let options = CreateOrderOptions {
            tick_size: Some(dec!(0.01)),
            neg_risk: Some(true),
        };
        let domain = PreparedOrderDomain::new(137, exchange_address_for(137, true).unwrap());
        for kind in [
            SigType::Eoa,
            SigType::PolyProxy,
            SigType::PolyGnosisSafe,
            SigType::Poly1271,
        ] {
            let funder = (kind != SigType::Eoa).then_some(wallet);
            let builder = OrderBuilder::new(portable.clone(), Some(kind), funder);
            let path = builder
                .prepare_order_path(137, "123", dec!(0.01), true, None, None)
                .unwrap();
            let args = OrderArgs::new("123", dec!(0.50), dec!(10), Side::BUY);
            for signed in [
                builder.create_order(137, &args, &options).unwrap(),
                path.create_limit_order(args.side, args.price, args.size, None)
                    .unwrap(),
            ] {
                // Replay the actual salt and timestamp with the portable signer.
                let message = SignedOrderMessage {
                    salt: U256::from(signed.salt),
                    maker: funder.unwrap_or(portable.address()),
                    signer: if kind == SigType::Poly1271 {
                        wallet
                    } else {
                        portable.address()
                    },
                    token_id: U256::from(123),
                    maker_amount: U256::from(5_000_000),
                    taker_amount: U256::from(10_000_000),
                    side: Side::BUY as u8,
                    signature_type: kind as u8,
                    timestamp: signed.timestamp.parse().unwrap(),
                    metadata: B256::ZERO,
                    builder: B256::ZERO,
                };
                let expected = match kind {
                    SigType::Poly1271 => sign_poly1271_order_message_with_domain(
                        &portable, message, &domain, wallet, 137,
                    ),
                    _ => crate::auth::sign_order_message_with_domain(&portable, message, &domain),
                }
                .unwrap();
                assert_eq!(signed.signature, expected, "{kind:?}");
            }
        }
    }

    #[test]
    fn test_poly1271_order_uses_deposit_wallet_as_signer_and_wrapped_signature() {
        let signer: PrivateKeySigner =
            "0x2222222222222222222222222222222222222222222222222222222222222222"
                .parse()
                .expect("valid private key");
        let funder = Address::from_str("0x000000000000000000000000000000000000d077").unwrap();
        let builder = OrderBuilder::new(signer, Some(SigType::Poly1271), Some(funder));

        let order = builder
            .create_order(
                137,
                &OrderArgs {
                    token_id: "123456".to_string(),
                    price: Decimal::from_str("0.50").unwrap(),
                    size: Decimal::from_str("10").unwrap(),
                    side: Side::BUY,
                    expiration: None,
                    builder_code: Some(BYTES32_ZERO.to_string()),
                    metadata: Some(BYTES32_ZERO.to_string()),
                },
                &CreateOrderOptions {
                    tick_size: Some(Decimal::from_str("0.01").unwrap()),
                    neg_risk: Some(false),
                },
            )
            .unwrap();

        let funder_checksum = funder.to_checksum(None);
        assert_eq!(order.maker, funder_checksum);
        assert_eq!(order.signer, funder_checksum);
        assert_eq!(order.signature_type, SigType::Poly1271 as u8);
        assert!(order.signature.starts_with("0x"));
        assert!(
            order.signature.len() > 600,
            "POLY_1271 signature should be ERC-7739 wrapped"
        );
    }

    #[test]
    fn test_prepared_order_path_creates_equivalent_limit_order_fields() {
        let builder = test_builder();
        let args = OrderArgs {
            token_id: "123456".to_string(),
            price: Decimal::from_str("0.45").unwrap(),
            size: Decimal::from_str("12.34").unwrap(),
            side: Side::BUY,
            expiration: Some(1_900_000_000),
            builder_code: Some(BYTES32_ZERO.to_string()),
            metadata: None,
        };
        let options = CreateOrderOptions {
            tick_size: Some(Decimal::from_str("0.01").unwrap()),
            neg_risk: Some(false),
        };

        let order = builder.create_order(137, &args, &options).unwrap();
        let prepared = builder
            .prepare_order_path(
                137,
                args.token_id.clone(),
                options.tick_size.unwrap(),
                options.neg_risk.unwrap(),
                args.builder_code.as_deref(),
                args.metadata.as_deref(),
            )
            .unwrap();
        let prepared_order = prepared
            .create_limit_order(args.side, args.price, args.size, args.expiration)
            .unwrap();

        assert_eq!(prepared_order.maker, order.maker);
        assert_eq!(prepared_order.signer, order.signer);
        assert_eq!(prepared_order.token_id, order.token_id);
        assert_eq!(prepared_order.maker_amount, order.maker_amount);
        assert_eq!(prepared_order.taker_amount, order.taker_amount);
        assert_eq!(prepared_order.expiration, order.expiration);
        assert_eq!(prepared_order.side, order.side);
        assert_eq!(prepared_order.signature_type, order.signature_type);
        assert_eq!(prepared_order.metadata, order.metadata);
        assert_eq!(prepared_order.builder, order.builder);
        assert!(prepared_order.signature.starts_with("0x"));
    }

    #[test]
    fn test_prepared_market_order_rejects_unsupported_order_type() {
        let builder = test_builder();
        let prepared = builder
            .prepare_order_path(
                137,
                "123456",
                Decimal::from_str("0.01").unwrap(),
                false,
                None,
                None,
            )
            .unwrap();

        let err = prepared
            .create_market_order(
                Side::BUY,
                Decimal::from_str("10").unwrap(),
                Decimal::from_str("0.45").unwrap(),
                OrderType::GTC,
            )
            .unwrap_err();

        assert!(matches!(err, PolyfillError::Validation { .. }));
    }

    #[test]
    fn market_order_builder_preserves_share_and_collateral_units() {
        let builder = test_builder();
        let options = CreateOrderOptions {
            tick_size: Some(dec!(0.01)),
            neg_risk: Some(false),
        };
        let args = MarketOrderArgs::new("123", dec!(5), Side::BUY, OrderType::FOK);
        let price = dec!(0.50);
        let borrowed = &args.in_shares();
        for shares in [
            builder
                .create_market_order(137, borrowed, price, &options)
                .unwrap(),
            builder
                .create_market_order(137, args.in_shares(), price, &options)
                .unwrap(),
        ] {
            assert_eq!(shares.maker_amount, "2500000");
            assert_eq!(shares.taker_amount, "5000000");
        }

        let collateral = builder
            .create_market_order(137, &args, price, &options)
            .unwrap();
        assert_eq!(collateral.maker_amount, "5000000");
        assert_eq!(collateral.taker_amount, "10000000");
    }

    #[test]
    fn market_order_builder_validates_share_buys_before_rounding() {
        let builder = test_builder();
        let options = CreateOrderOptions {
            tick_size: Some(dec!(0.01)),
            neg_risk: Some(false),
        };
        let mut args = MarketOrderArgs::new("123", dec!(5.001), Side::BUY, OrderType::FAK);
        let sign = |args: &MarketOrderArgs| {
            builder.create_market_order(137, args.in_shares(), dec!(0.5), &options)
        };
        assert!(matches!(sign(&args), Err(PolyfillError::Validation { .. })));
        args.amount = dec!(5);
        args.user_usdc_balance = Some(dec!(1));
        assert!(matches!(sign(&args), Err(PolyfillError::Validation { .. })));
    }

    #[test]
    fn test_create_market_order_supports_fak() {
        let builder = test_builder();
        let order = builder
            .create_market_order(
                137,
                &MarketOrderArgs {
                    token_id: "123456".to_string(),
                    amount: Decimal::from_str("10.0").unwrap(),
                    side: Side::BUY,
                    order_type: OrderType::FAK,
                    price_limit: None,
                    user_usdc_balance: None,
                    builder_code: None,
                    metadata: None,
                },
                Decimal::from_str("0.25").unwrap(),
                &CreateOrderOptions {
                    tick_size: Some(Decimal::from_str("0.01").unwrap()),
                    neg_risk: Some(false),
                },
            )
            .unwrap();

        assert_eq!(order.side, "BUY");
        assert!(!order.timestamp.is_empty());
    }

    #[test]
    fn test_adjust_buy_amount_for_fees_uses_builder_rate_decimal() {
        let adjusted = adjust_buy_amount_for_fees(
            Decimal::from_str("100").unwrap(),
            Decimal::from_str("0.5").unwrap(),
            Decimal::from_str("100").unwrap(),
            Decimal::ZERO,
            0,
            Decimal::from_str("0.01").unwrap(),
        )
        .unwrap();

        assert_eq!(adjusted, Decimal::from_str("99.009900").unwrap());
    }

    #[test]
    fn test_adjust_buy_amount_for_fees_rejects_zero_after_truncation() {
        let err = adjust_buy_amount_for_fees(
            Decimal::from_str("1").unwrap(),
            Decimal::from_str("0.5").unwrap(),
            Decimal::from_str("0.0000009").unwrap(),
            Decimal::ZERO,
            0,
            Decimal::ZERO,
        )
        .unwrap_err();

        assert!(matches!(err, PolyfillError::Validation { .. }));
    }

    #[test]
    fn signing_requires_exact_tick_multiples() {
        let builder = test_builder();
        for (tick, price, off_tick, cost, shares) in [
            (dec!(0.01), dec!(0.52), dec!(0.506), "5205200", "19230700"),
            (dec!(0.005), dec!(0.505), dec!(0.501), "5055050", "19801980"),
            (
                dec!(0.0025),
                dec!(0.5025),
                dec!(0.5026),
                "5030025",
                "19900497",
            ),
        ] {
            let options = CreateOrderOptions {
                tick_size: Some(tick),
                neg_risk: Some(false),
            };
            let path = builder
                .prepare_order_path(137, "123", tick, false, None, None)
                .unwrap();
            let mut args = OrderArgs::new("123", price, dec!(10.01), Side::BUY);
            let buy = MarketOrderArgs::new("123", dec!(10), Side::BUY, OrderType::FOK);
            let limit = builder.create_order(137, &args, &options).unwrap();
            assert_eq!(limit.maker_amount, cost);
            assert_eq!(limit.taker_amount, "10010000");
            let market = path
                .create_market_order(buy.side, buy.amount, price, buy.order_type)
                .unwrap();
            assert_eq!(market.maker_amount, "10000000");
            assert_eq!(market.taker_amount, shares);

            args.price = off_tick;
            assert!(builder.create_order(137, &args, &options).is_err());
            assert!(path
                .create_limit_order(args.side, off_tick, args.size, None)
                .is_err());
            assert!(builder
                .create_market_order(137, &buy, off_tick, &options)
                .is_err());
            assert!(path
                .create_market_order(buy.side, buy.amount, off_tick, buy.order_type)
                .is_err());
        }
    }

    #[test]
    fn market_buys_match_signed_amounts_from_fine_tick_settlements() {
        // These are the taker order inputs from matchOrders. The shares filled
        // at the resting price can differ from the signed share amount.
        for (exchange, amount, price, maker, taker) in [
            // https://polygonscan.com/tx/0x824d898eb2767a6cb802463542763d49dc2a9fa5b63166f79bdc7af2f310c45c
            (Exchange::V2, dec!(1.31), dec!(0.017), "1310000", "77058820"),
            // https://polygonscan.com/tx/0xd0985e46adbf465a50790198ed92151ddfc6ca1de6203df9e44511b6e3e6de11
            (Exchange::V3, dec!(6.59), dec!(0.507), "6590000", "12998020"),
        ] {
            let builder = test_builder().with_exchange(exchange);
            let tick = dec!(0.001);
            let path = builder
                .prepare_order_path(137, "123", tick, false, None, None)
                .unwrap();
            let args = MarketOrderArgs::new("123", amount, Side::BUY, OrderType::FOK);
            let options = CreateOrderOptions {
                tick_size: Some(tick),
                neg_risk: Some(false),
            };
            for order in [
                builder
                    .create_market_order(137, &args, price, &options)
                    .unwrap(),
                path.create_market_order(args.side, amount, price, args.order_type)
                    .unwrap(),
            ] {
                assert_eq!(order.maker_amount, maker);
                assert_eq!(order.taker_amount, taker);
            }
        }
    }

    #[test]
    fn signing_rejects_amounts_that_round_to_zero() {
        let builder = test_builder();
        let options = CreateOrderOptions {
            tick_size: Some(dec!(0.01)),
            neg_risk: Some(false),
        };
        let path = builder
            .prepare_order_path(137, "123", dec!(0.01), false, None, None)
            .unwrap();
        for side in [Side::BUY, Side::SELL] {
            let limit = OrderArgs::new("123", dec!(0.50), dec!(0.009975), side);
            let market = MarketOrderArgs::new("123", limit.size, side, OrderType::FAK);
            assert!(builder.create_order(137, &limit, &options).is_err());
            assert!(builder
                .create_market_order(137, &market, limit.price, &options)
                .is_err());
            assert!(path
                .create_limit_order(side, limit.price, limit.size, None)
                .is_err());
            assert!(path
                .create_market_order(side, limit.size, limit.price, market.order_type)
                .is_err());
            path.create_limit_order(side, dec!(0.50), dec!(0.01), None)
                .unwrap();
        }
    }

    #[test]
    fn signing_checks_the_supplied_market_price_against_the_limit() {
        let builder = test_builder();
        let options = CreateOrderOptions {
            tick_size: Some(dec!(0.01)),
            neg_risk: Some(false),
        };
        for (side, price) in [(Side::BUY, dec!(0.51)), (Side::SELL, dec!(0.49))] {
            let mut args = MarketOrderArgs::new("123", dec!(10), side, OrderType::FOK);
            args.price_limit = Some(dec!(0.50));
            let err = builder
                .create_market_order(137, &args, price, &options)
                .unwrap_err();
            assert!(err.to_string().contains("violates price_limit"));
        }
    }

    #[test]
    fn signing_rejects_a_market_buy_that_can_cross_a_higher_price() {
        let builder = test_builder();
        let path = builder
            .prepare_order_path(137, "123", dec!(0.1), false, None, None)
            .unwrap();
        // 0.01 / 0.011 shares implies a price above 0.9001.
        assert!(path
            .create_market_order(Side::BUY, dec!(0.01), dec!(0.9), OrderType::FOK)
            .is_err());
        let order = path
            .create_market_order(Side::BUY, dec!(9), dec!(0.9), OrderType::FOK)
            .unwrap();
        assert_eq!(order.taker_amount, "10000000");
    }

    #[test]
    fn test_market_order_amounts_differ_for_buy_and_sell() {
        let builder = test_builder();
        let round_config = parse_round_config(Decimal::from_str("0.01").unwrap()).unwrap();

        let (buy_maker, buy_taker) = builder
            .get_market_order_amounts(
                Side::BUY,
                Decimal::from_str("10").unwrap(),
                Decimal::from_str("0.25").unwrap(),
                &round_config,
                Decimal::ZERO,
            )
            .unwrap();
        let (sell_maker, sell_taker) = builder
            .get_market_order_amounts(
                Side::SELL,
                Decimal::from_str("10").unwrap(),
                Decimal::from_str("0.25").unwrap(),
                &round_config,
                Decimal::ZERO,
            )
            .unwrap();

        assert_eq!(buy_maker, U256::from(10_000_000));
        assert_eq!(buy_taker, U256::from(40_000_000));
        assert_eq!(sell_maker, U256::from(10_000_000));
        assert_eq!(sell_taker, U256::from(2_500_000));
    }

    #[test]
    fn test_calculate_market_price_sweeps_rest_levels_best_first() {
        let builder = test_builder();
        // REST bids ascend and asks descend, so the best level is last.
        for (side, prices, amounts) in [
            (Side::SELL, ["0.48", "0.50"], ["5", "10", "15", "20", "25"]),
            (
                Side::BUY,
                ["0.52", "0.50"],
                ["2.5", "5", "7.5", "10.2", "12.5"],
            ),
        ] {
            let levels: Vec<_> = prices
                .map(|price| crate::types::BookLevel {
                    price: Decimal::from_str(price).unwrap(),
                    size: Decimal::from(10),
                })
                .into_iter()
                .collect();
            for order_type in [OrderType::FOK, OrderType::FAK] {
                for (index, amount) in amounts.into_iter().enumerate() {
                    let result = builder.calculate_market_price(
                        &levels,
                        Decimal::from_str(amount).unwrap(),
                        side,
                        order_type,
                    );
                    if index == 4 && order_type == OrderType::FOK {
                        assert!(result.is_err());
                    } else {
                        let expected = if index < 2 {
                            levels[1].price
                        } else {
                            levels[0].price
                        };
                        assert_eq!(
                            result.unwrap(),
                            expected,
                            "{side:?} {order_type:?} {amount}"
                        );
                    }
                }
                assert!(builder
                    .calculate_market_price(&[], Decimal::ONE, side, order_type)
                    .is_err());
            }
        }
    }

    #[test]
    fn test_signed_order_json_uses_camel_case_wire_shape() {
        let builder = test_builder();
        let order = builder
            .create_order(
                137,
                &OrderArgs {
                    token_id: "123456".to_string(),
                    price: Decimal::from_str("0.55").unwrap(),
                    size: Decimal::from_str("5.0").unwrap(),
                    side: Side::SELL,
                    expiration: Some(1_900_000_000),
                    builder_code: None,
                    metadata: Some(BYTES32_ZERO.to_string()),
                },
                &CreateOrderOptions {
                    tick_size: Some(Decimal::from_str("0.01").unwrap()),
                    neg_risk: Some(true),
                },
            )
            .unwrap();

        let json = serde_json::to_value(order).unwrap();
        assert!(matches!(json.get("tokenId"), Some(Value::String(_))));
        assert!(matches!(json.get("makerAmount"), Some(Value::String(_))));
        assert!(matches!(json.get("takerAmount"), Some(Value::String(_))));
        assert!(matches!(json.get("signatureType"), Some(Value::Number(_))));
    }

    #[test]
    fn test_seed_generation_uniqueness() {
        let mut seeds = std::collections::HashSet::new();

        // Generate 1000 seeds and ensure they're all unique
        for _ in 0..1000 {
            let seed = generate_seed();
            assert!(seeds.insert(seed), "Duplicate seed generated");
        }
    }

    #[test]
    fn test_seed_generation_range() {
        for _ in 0..100 {
            let seed = generate_seed();
            // Seeds should be positive and within reasonable range
            assert!(seed > 0);
            assert!(seed < u64::MAX);
        }
    }
}
