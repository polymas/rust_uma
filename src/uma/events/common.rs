use crate::model::EventKind;

/// Only the on-chain fields the hot path (dedup, enrichment, `latest_block`
/// gauge) or the wire schema actually reads. Everything else the raw log
/// carries (contract address, block hash, transaction index, ...) is
/// deliberately not parsed out here — it was decoded, stored, and never read
/// again, purely for a wire field that no longer exists. Reconstructable via
/// `transaction_hash` from any Polygon RPC if ever needed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ChainLog {
    pub block_number: u64,
    pub transaction_hash: [u8; 32],
    pub log_index: u32,
    pub upstream_received_at_us: u64,
    pub removed: bool,
}

/// Only the ancillary fields actually used: `question_id` for the on-chain
/// binary-adapter condition_id fallback, `market_id` for enrichment lookup.
/// The question text and res_data/initializer used to be parsed here too,
/// but nothing has read them since the wire schema dropped `question`/
/// `resolution_p1..p4` — see `proto/polyuma/wire/v1/uma.proto`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PolymarketAncillary {
    pub question_id: [u8; 32],
    pub market_id: Option<u64>,
}

/// Which Polymarket settlement stack a request belongs to. Decided at decode
/// time from the requester address alone (`V3_REQUESTERS`), never guessed
/// from the ancillary text.
///
/// - `V2`: the UmaCtfAdapter family. Ancillary is text carrying
///   `market_id: N`; the adapter writes the result to ConditionalTokens.
/// - `V3`: UMA's OOReporter (`0x53703dd6…8218`) acting for Polymarket's
///   OracleAggregator. Ancillary is JSON; `integration_id` is the Gamma
///   market id for the binary shapes. See 知识库
///   `Polymarket/rust_uma 接入 V3 调研与过渡设计-2026-12-04.md`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Route {
    V2,
    V3(V3Shape),
}

/// Whether a V3 request has a shape this service can map to one market.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum V3Shape {
    /// `YES_OR_NO_QUERY`, JSON `type` 1, `integration` "polymarket":
    /// a binary or incremental Neg Risk request. `integration_id` is a Gamma
    /// market id and the price convention equals V2's (1e18 = token 0).
    Binary,
    /// Atomic Neg Risk: identifier `NUMERICAL`, JSON `type` 2. One request
    /// settles a whole Gamma event: price `k * 1e18` means the condition
    /// with index `k` resolves Yes and every other one No.
    /// `integration_id` is a Gamma **event** id whose number collides with
    /// old market ids (1496120 is both a 2026-11 event and a 2026-03
    /// Valorant market), so it is only ever looked up in the event index.
    Atomic { event_id: u64 },
    /// Anything else. Never broadcast.
    Unsupported,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PriceRequest {
    pub requester: [u8; 20],
    pub condition_id: [u8; 32],
    pub ancillary: PolymarketAncillary,
    pub proposed_price: [u8; 32],
    pub route: Route,
    /// Unix seconds at which the proposal's liveness ends, from
    /// `ProposePrice.expirationTimestamp`. 0 for a dispute (the event has no
    /// such field) and for records rebuilt from an older WAL.
    pub expires_at_unix: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ProposePrice {
    pub chain: ChainLog,
    pub request: PriceRequest,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DisputePrice {
    pub chain: ChainLog,
    pub request: PriceRequest,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum UmaEvent {
    ProposePrice(ProposePrice),
    DisputePrice(DisputePrice),
}

impl UmaEvent {
    pub fn kind(&self) -> EventKind {
        match self {
            Self::ProposePrice(_) => EventKind::Propose,
            Self::DisputePrice(_) => EventKind::Dispute,
        }
    }

    pub fn chain(&self) -> &ChainLog {
        match self {
            Self::ProposePrice(event) => &event.chain,
            Self::DisputePrice(event) => &event.chain,
        }
    }

    pub fn request(&self) -> &PriceRequest {
        match self {
            Self::ProposePrice(event) => &event.request,
            Self::DisputePrice(event) => &event.request,
        }
    }

    pub fn market_id(&self) -> u64 {
        self.request().ancillary.market_id.unwrap_or_default()
    }

    pub fn route(&self) -> Route {
        self.request().route
    }
}
