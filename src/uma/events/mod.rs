pub mod ancillary;
pub mod common;
mod dispute_price;
mod propose_price;

use serde::{Deserialize, Serialize};
use sha3::{Digest, Keccak256};
use thiserror::Error;

use self::{
    ancillary::{V3Target, parse_ancillary, v3_target},
    common::{ChainLog, PriceRequest, Route, UmaEvent, V3Shape},
};

pub const TOPIC_PROPOSE_PRICE: &str =
    "0x6e51dd00371aabffa82cd401592f76ed51e98a9ea4b58751c70463a2c78b5ca1";
pub const TOPIC_DISPUTE_PRICE: &str =
    "0x5165909c3d1c01c5d1e121ac6f6d01dda1ba24bc9e1f975b5a375339c15be7f3";

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcLog {
    pub address: String,
    pub topics: Vec<String>,
    pub data: String,
    pub block_number: String,
    #[serde(default)]
    pub block_hash: String,
    pub transaction_hash: String,
    #[serde(default)]
    pub transaction_index: Option<String>,
    pub log_index: String,
    #[serde(default)]
    pub removed: bool,
}

#[derive(Debug, Error, PartialEq)]
pub enum DecodeError {
    #[error("emitter is not in the configured allowlist")]
    Emitter,
    #[error("unsupported or missing topic")]
    Topic,
    #[error("invalid hex in {0}")]
    Hex(&'static str),
    #[error("invalid numeric value in {0}")]
    Number(&'static str),
    #[error("ABI payload is too short")]
    ShortData,
    #[error("invalid dynamic ABI offset")]
    DynamicOffset,
    #[error("ancillary data is not UTF-8")]
    AncillaryUtf8,
    /// The log decoded fine but its ancillary data carries no `market_id`,
    /// so it cannot be a Polymarket market request. Other projects share the
    /// same UMA oracle contract (e.g. requester 0x53703dd6… posts JSON
    /// ancillary player props in batches of 70–110 per tx). This is a normal
    /// skip, not a decode failure: the pipeline counts it separately
    /// (`foreign_requests_skipped_total`) so `decode_errors_total` keeps
    /// meaning "the log itself was malformed".
    #[error("Polymarket market_id is absent (requester 0x{})", hex::encode(.requester))]
    MissingMarketId { requester: [u8; 20] },
}

/// Collection (WSS subscribe / HTTP backfill) filters by event topic only,
/// never by emitter address — an oracle contract address can be upgraded or
/// rotated, so pinning to one is fragile. `allowed_emitters` is an optional,
/// **off-by-default** secondary filter for this decode step: empty (the
/// default) accepts a matching topic from any emitter, trading a known
/// "noise" cost (irrelevant events from unrelated projects that happen to
/// share UMA's ProposePrice/DisputePrice ABI, visible as decode/enrichment
/// misses further downstream) for never silently dropping a real Polymarket
/// event just because its emitter isn't in a possibly-stale allowlist. Pass
/// a non-empty list only when you deliberately want the stricter behavior.
pub fn decode_signal_log(
    raw: &RpcLog,
    received_at_us: u64,
    allowed_emitters: &[[u8; 20]],
    require_market_id: bool,
) -> Result<UmaEvent, DecodeError> {
    decode_signal_log_with(
        raw,
        received_at_us,
        &DecodeOptions {
            allowed_emitters,
            require_market_id,
            v3_requesters: &[],
        },
    )
}

pub struct DecodeOptions<'a> {
    pub allowed_emitters: &'a [[u8; 20]],
    pub require_market_id: bool,
    /// Requesters whose requests are Polymarket V3 (UMA's OOReporter). Empty
    /// = V3 handling off: such a request has no `market_id` and falls out as
    /// `MissingMarketId`, exactly as before V3 support existed.
    pub v3_requesters: &'a [[u8; 20]],
}

/// `decode_signal_log` plus V3 routing. A request from a `v3_requesters`
/// address always decodes to `Route::V3(..)` and is never rejected for a
/// missing `market_id`: an unsupported shape comes back as a normal event
/// with `market_id == None`, so the pipeline can deduplicate it before
/// counting it (a decode error is counted once per delivered copy).
pub fn decode_signal_log_with(
    raw: &RpcLog,
    received_at_us: u64,
    options: &DecodeOptions<'_>,
) -> Result<UmaEvent, DecodeError> {
    let emitter = decode_fixed::<20>(&raw.address, "address")?;
    let allowed_emitters = options.allowed_emitters;
    if !allowed_emitters.is_empty() && !allowed_emitters.iter().any(|allowed| allowed == &emitter) {
        return Err(DecodeError::Emitter);
    }
    let v3 = options.v3_requesters;
    let event = match raw.topics.first().map(|topic| topic.to_ascii_lowercase()) {
        Some(topic) if topic == TOPIC_PROPOSE_PRICE => {
            propose_price::parse(raw, received_at_us, v3)?
        }
        Some(topic) if topic == TOPIC_DISPUTE_PRICE => {
            dispute_price::parse(raw, received_at_us, v3)?
        }
        _ => return Err(DecodeError::Topic),
    };
    if matches!(event.route(), Route::V3(_)) {
        return Ok(event);
    }
    if options.require_market_id && event.market_id() == 0 {
        return Err(DecodeError::MissingMarketId {
            requester: event.request().requester,
        });
    }
    Ok(event)
}

fn parse_data(raw: &RpcLog, words: usize) -> Result<Vec<u8>, DecodeError> {
    let data = decode_hex(&raw.data, "data")?;
    (data.len() >= words * 32)
        .then_some(data)
        .ok_or(DecodeError::ShortData)
}

fn build_chain(raw: &RpcLog, received_at_us: u64) -> Result<ChainLog, DecodeError> {
    Ok(ChainLog {
        block_number: parse_hex_u64(&raw.block_number, "blockNumber")?,
        transaction_hash: decode_fixed::<32>(&raw.transaction_hash, "transactionHash")?,
        log_index: parse_hex_u64(&raw.log_index, "logIndex")?
            .try_into()
            .map_err(|_| DecodeError::Number("logIndex"))?,
        upstream_received_at_us: received_at_us,
        removed: raw.removed,
    })
}

/// `expires_at_unix` is the caller's: only ProposePrice carries it.
fn parse_request(
    raw: &RpcLog,
    data: &[u8],
    v3_requesters: &[[u8; 20]],
    expires_at_unix: u64,
) -> Result<PriceRequest, DecodeError> {
    let requester = topic_address(&raw.topics[1])?;
    let raw_ancillary = dynamic_word(data, 2)?;
    let mut ancillary = parse_ancillary(raw_ancillary)?;
    let route = if v3_requesters.contains(&requester) {
        // The JSON rules are the only source of a market id on this route. A
        // text `market_id:` that happens to appear inside the rules (they
        // embed free-form descriptions) must not be picked up.
        // `market_id` stays `None` for an atomic request: its id names a
        // Gamma event, and must not reach any market-id lookup.
        ancillary.market_id = None;
        Route::V3(match v3_target(&word(data, 0), raw_ancillary) {
            Some(V3Target::Market(id)) => {
                ancillary.market_id = Some(id);
                V3Shape::Binary
            }
            Some(V3Target::Event(event_id)) => V3Shape::Atomic { event_id },
            None => V3Shape::Unsupported,
        })
    } else {
        Route::V2
    };
    Ok(PriceRequest {
        condition_id: derive_binary_condition_id(&requester, &ancillary.question_id),
        requester,
        ancillary,
        proposed_price: word(data, 3),
        route,
        expires_at_unix,
    })
}

/// V3 ids are structured, not hashes (Polymarket `Ids.sol`):
/// `[module(1) | baseHash(16) | arity(2) | reserved(8) | resolutionChain(2) |
/// conditionIndex(2) | outcome(1)]`. Module is 1 (binary) or 2 (Neg Risk);
/// reserved and resolutionChain are zero, and so is a condition id's outcome
/// byte. A keccak-derived V2 id passes this by chance with probability
/// ~2^-95, where a first-byte test alone would misread 1 in 128.
pub fn is_v3_condition_id(condition_id: &[u8; 32]) -> bool {
    matches!(condition_id[0], 1 | 2)
        && condition_id[19..29].iter().all(|byte| *byte == 0)
        && condition_id[31] == 0
}

/// CTF condition ID for Polymarket's binary UMA adapters:
/// keccak256(abi.encodePacked(adapter, question_id, uint256(2))).
pub fn derive_binary_condition_id(requester: &[u8; 20], question_id: &[u8; 32]) -> [u8; 32] {
    let mut encoded = [0_u8; 84];
    encoded[..20].copy_from_slice(requester);
    encoded[20..52].copy_from_slice(question_id);
    encoded[83] = 2;
    Keccak256::digest(encoded).into()
}

fn topic_address(value: &str) -> Result<[u8; 20], DecodeError> {
    let topic = decode_fixed::<32>(value, "topic")?;
    Ok(topic[12..].try_into().expect("address slice"))
}

fn word(data: &[u8], index: usize) -> [u8; 32] {
    data[index * 32..(index + 1) * 32]
        .try_into()
        .expect("validated ABI word")
}

fn word_u64(data: &[u8], index: usize, field: &'static str) -> Result<u64, DecodeError> {
    let value = word(data, index);
    if value[..24].iter().any(|byte| *byte != 0) {
        return Err(DecodeError::Number(field));
    }
    Ok(u64::from_be_bytes(
        value[24..].try_into().expect("u64 word"),
    ))
}

fn dynamic_word(data: &[u8], index: usize) -> Result<&[u8], DecodeError> {
    let offset = word_u64(data, index, "dynamic offset")? as usize;
    let length_word = data
        .get(offset..offset + 32)
        .ok_or(DecodeError::DynamicOffset)?;
    if length_word[..24].iter().any(|byte| *byte != 0) {
        return Err(DecodeError::DynamicOffset);
    }
    let length = u64::from_be_bytes(length_word[24..].try_into().expect("length")) as usize;
    data.get(offset + 32..offset + 32 + length)
        .ok_or(DecodeError::DynamicOffset)
}

pub fn parse_hex_u64(value: &str, field: &'static str) -> Result<u64, DecodeError> {
    let raw = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value);
    u64::from_str_radix(raw, 16).map_err(|_| DecodeError::Number(field))
}

pub fn decode_fixed<const N: usize>(
    value: &str,
    field: &'static str,
) -> Result<[u8; N], DecodeError> {
    decode_hex(value, field)?
        .try_into()
        .map_err(|_| DecodeError::Hex(field))
}

fn decode_hex(value: &str, field: &'static str) -> Result<Vec<u8>, DecodeError> {
    let raw = value
        .strip_prefix("0x")
        .or_else(|| value.strip_prefix("0X"))
        .unwrap_or(value);
    hex::decode(raw).map_err(|_| DecodeError::Hex(field))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{model::EventKind, uma::events::common::UmaEvent};

    fn abi_word(value: u64) -> [u8; 32] {
        let mut word = [0_u8; 32];
        word[24..].copy_from_slice(&value.to_be_bytes());
        word
    }

    fn address_word(byte: u8) -> [u8; 32] {
        let mut word = [0_u8; 32];
        word[12..].fill(byte);
        word
    }

    fn topic_address(byte: u8) -> String {
        format!("0x{}", hex::encode(address_word(byte)))
    }

    fn log(topic: &str, dispute: bool) -> RpcLog {
        let ancillary = b"q: Will it happen? res_data: p1: 0, p2: 1, p3: 0.5, market_id: 42, initializer: 1111111111111111111111111111111111111111";
        let words = if dispute { 4 } else { 6 };
        let offset = words * 32;
        let mut data = vec![0_u8; offset + 32 + ancillary.len()];
        data[..32].fill(0x44);
        data[32..64].copy_from_slice(&abi_word(100));
        data[64..96].copy_from_slice(&abi_word(offset as u64));
        data[96..128].fill(0x55);
        if !dispute {
            data[128..160].copy_from_slice(&abi_word(200));
            data[160..192].copy_from_slice(&address_word(0x66));
        }
        data[offset..offset + 32].copy_from_slice(&abi_word(ancillary.len() as u64));
        data[offset + 32..].copy_from_slice(ancillary);
        let mut topics = vec![topic.into(), topic_address(1), topic_address(2)];
        if dispute {
            topics.push(topic_address(3));
        }
        RpcLog {
            address: format!("0x{}", "aa".repeat(20)),
            topics,
            data: format!("0x{}", hex::encode(data)),
            block_number: "0xa".into(),
            block_hash: format!("0x{}", "bb".repeat(32)),
            transaction_hash: format!("0x{}", "cc".repeat(32)),
            transaction_index: Some("0x2".into()),
            log_index: "0x4".into(),
            removed: false,
        }
    }

    #[test]
    fn propose_parser_returns_all_business_fields() {
        let event =
            decode_signal_log(&log(TOPIC_PROPOSE_PRICE, false), 999, &[[0xaa; 20]], true).unwrap();
        let UmaEvent::ProposePrice(event) = event else {
            panic!("wrong event")
        };
        assert_eq!(event.chain.transaction_hash, [0xcc; 32]);
        assert_eq!(event.request.ancillary.market_id, Some(42));
        assert_eq!(
            event.request.condition_id,
            derive_binary_condition_id(&[1; 20], &event.request.ancillary.question_id)
        );
        assert_eq!(event.request.proposed_price, [0x55; 32]);
    }

    #[test]
    fn dispute_parser_returns_all_business_fields() {
        let event =
            decode_signal_log(&log(TOPIC_DISPUTE_PRICE, true), 999, &[[0xaa; 20]], true).unwrap();
        let UmaEvent::DisputePrice(event) = event else {
            panic!("wrong event")
        };
        assert_eq!(event.request.requester, [1; 20]);
        assert_eq!(event.request.ancillary.market_id, Some(42));
    }

    #[test]
    fn empty_allowlist_accepts_any_emitter() {
        // Default posture: collection filters by topic only, never by
        // address. An empty allowlist must not reject a real event just
        // because its emitter isn't in some (possibly stale) list.
        decode_signal_log(&log(TOPIC_PROPOSE_PRICE, false), 999, &[], true)
            .expect("empty allowlist must accept any emitter");
    }

    #[test]
    fn non_empty_allowlist_still_rejects_unknown_emitter() {
        // Opting into the stricter mode (non-empty UMA_CONTRACT_ADDRESSES)
        // must still work as a deliberate, explicit choice.
        let error = decode_signal_log(&log(TOPIC_PROPOSE_PRICE, false), 999, &[[0xbb; 20]], true)
            .unwrap_err();
        assert_eq!(error, DecodeError::Emitter);
    }

    #[test]
    fn derives_verified_polygon_condition_id() {
        // Polygon tx 0x8fe36e6b5843d91c93504161f2d969ac79940222a8ccddbd5d21d65fd3354031.
        let requester =
            decode_fixed::<20>("0x157ce2d672854c848c9b79c49a8cc6cc89176a49", "requester").unwrap();
        let question_id = decode_fixed::<32>(
            "0xd8953cc3529be11caeaf510a70b3065c681463c0b56b4b117479f35d3a6bc80a",
            "question_id",
        )
        .unwrap();
        let expected = decode_fixed::<32>(
            "0xab6a43129f0cd1ae5fee650d64da2f849f2e572cb613e295ca1f6f83fe2d0774",
            "condition_id",
        )
        .unwrap();

        assert_eq!(
            derive_binary_condition_id(&requester, &question_id),
            expected
        );
    }

    #[test]
    fn neg_risk_event_binary_formula_yields_wrong_condition_id() {
        // Real Polygon tx
        // 0x96bdaafcd0f9f498f4b76e0f7169c8e28aee2d851b39197f3cee16825a43db6d:
        // ProposePrice for Gamma market 907474 ("Will Candidate Z win the 2026
        // Massachusetts Governor Republican primary election?"), a Neg Risk
        // market (requester is Polymarket's "Neg Risk UMA CTF Adapter",
        // 0x2F5e3684cb1F318ec51b00Edba38d79Ac2c0aA9d). Captured via eth_getLogs
        // and cross-checked against https://gamma-api.polymarket.com/markets/907474
        // in the same session that added this test.
        let raw = RpcLog {
            address: "0xee3afe347d5c74317041e2618c49534daf887c24".into(),
            topics: vec![
                TOPIC_PROPOSE_PRICE.into(),
                "0x0000000000000000000000002f5e3684cb1f318ec51b00edba38d79ac2c0aa9d".into(),
                "0x000000000000000000000000ca323ed4e6dd651368c754d7c5a9d345e5c81829".into(),
            ],
            data: "0x5945535f4f525f4e4f5f51554552590000000000000000000000000000000000000000000000000000000000000000000000000000000000000000006939e7e600000000000000000000000000000000000000000000000000000000000000c00000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000006a978df20000000000000000000000002791bca1f2de4661ed88a30c99a7a9449aa8417400000000000000000000000000000000000000000000000000000000000003fa713a207469746c653a2057696c6c2043616e646964617465205a2077696e207468652032303236204d61737361636875736574747320476f7665726e6f722052657075626c6963616e207072696d61727920656c656374696f6e3f2c206465736372697074696f6e3a2054686973206d61726b65742077696c6c207265736f6c7665206163636f7264696e6720746f207468652077696e6e6572206f66207468652052657075626c6963616e205072696d61727920666f7220476f7665726e6f72206f66204d6173736163687573657474732c207363686564756c656420746f2074616b6520706c616365206f6e2053657074656d62657220312c20323032362e205265736f6c7574696f6e2077696c6c206265206261736564206f6e20746865206f766572616c6c2077696e6e6572206f6620746865207072696d6172792c20696e636c7564696e6720616e7920706f74656e7469616c207365636f6e6420726f756e64206f722072756e2d6f66662e0a0a4966206e6f2032303236204d6173736163687573657474732047756265726e61746f7269616c2052657075626c6963616e205072696d6172792074616b657320706c6163652c2074686973206d61726b65742077696c6c207265736f6c766520746f20e2809c4f746865722ee2809d0a0a546865207265736f6c7574696f6e20736f7572636520666f722074686973206d61726b65742077696c6c20626520746865206669727374206f6666696369616c20616e6e6f756e63656d656e74206f662074686520726573756c74732066726f6d20746865204d6173736163687573657474732052657075626c6963616e2050617274793b20686f77657665722c20616e206f7665727768656c6d696e6720636f6e73656e737573206f66206372656469626c65207265706f7274696e67206d617920737566666963652e206d61726b65745f69643a20393037343734207265735f646174613a2070313a20302c2070323a20312c2070333a20302e352e20576865726520703120636f72726573706f6e647320746f204e6f2c20703220746f205965732c20703320746f20756e6b6e6f776e2e20546869732072657175657374204d555354206f6e6c79207265736f6c766520746f207031206f722070322e202055706461746573206d61646520627920746865207175657374696f6e2063726561746f7220766961207468652062756c6c6574696e20626f617264206174203078324635653336383463623146333138656335316230304564626133386437394163326330614139642073686f756c6420626520636f6e736964657265642e2c696e697469616c697a65723a39313433306361643264333937353736363439393731376661306436366137386438313465356335000000000000".into(),
            block_number: "0x58c2286".into(),
            block_hash: "0xf50109a4c9ab6bbf0360e5909c78fadce725a2374fe01b31994bae2680a99932".into(),
            transaction_hash: "0x96bdaafcd0f9f498f4b76e0f7169c8e28aee2d851b39197f3cee16825a43db6d".into(),
            transaction_index: Some("0x6f".into()),
            log_index: "0x816".into(),
            removed: false,
        };
        let emitter = decode_fixed::<20>(&raw.address, "address").unwrap();
        let event = decode_signal_log(&raw, 1, &[emitter], true).unwrap();
        let request = event.request();

        assert_eq!(request.ancillary.market_id, Some(907_474));

        // Gamma's authoritative condition_id for market 907474 (confirmed to equal
        // keccak256(NegRiskAdapter ++ realQuestionId ++ 2), where realQuestionId is
        // NOT keccak256(ancillary_data) — see Catalog::resolve's doc comment).
        let gamma_condition_id = decode_fixed::<32>(
            "0xa50547851bf565603ad7e866d9d2aa2c6c2ee77b2d390e581bf2e8a53b466902",
            "condition_id",
        )
        .unwrap();

        // The binary-adapter formula must NOT be trusted for this market: it
        // produces a different value than Gamma's real condition_id. This is why
        // enrichment resolution (Catalog::resolve) tries market_id first.
        assert_ne!(request.condition_id, gamma_condition_id);
    }

    /// Real Polygon logs captured via eth_getTransactionReceipt on 2026-11-12
    /// from the two biggest non-Polymarket requesters seen in production
    /// (tx 0x0638d16f… from 0x53703dd6…, JSON ancillary, and tx 0xe0c452c1…
    /// from 0x69c47de9…, text ancillary without market_id). The 0x53703dd6
    /// requests mirror Polymarket NBA prop titles but their condition_id is
    /// not in Gamma; the real Polymarket markets resolve via adapter
    /// 0x65070BE9…. Both must be classified as `MissingMarketId` carrying the
    /// requester, never as a hard decode failure.
    #[test]
    fn real_foreign_requests_are_classified_as_missing_market_id() {
        let logs: Vec<RpcLog> =
            serde_json::from_str(include_str!("testdata/foreign_requests.json")).unwrap();
        let expected = [
            "53703dd6129d723066b6362510e5ae2fecd48218",
            "69c47de9d4d3dad79590d61b9e05918e03775f24",
        ];
        assert_eq!(logs.len(), expected.len());
        for (raw, requester) in logs.iter().zip(expected) {
            let error = decode_signal_log(raw, 1, &[], true).unwrap_err();
            assert_eq!(
                error,
                DecodeError::MissingMarketId {
                    requester: decode_fixed::<20>(requester, "requester").unwrap()
                }
            );
            // With the check off they still decode into a full event — the
            // ABI itself is well-formed.
            let event = decode_signal_log(raw, 1, &[], false).unwrap();
            assert_eq!(event.market_id(), 0);
        }
    }

    // ---- Polymarket V3 (OracleAggregator via UMA's OOReporter) ----
    //
    // `testdata/v3_requests.json`: real logs of the Managed OO
    // 0x2c0367a9…58b1 with requester 0x53703dd6…8218, fetched with
    // `eth_getTransactionReceipt` on 2026-12-04 and unmodified. Expected
    // market ids and condition ids were cross-checked against
    // https://gamma-api.polymarket.com/markets/<id> in the same session.
    //
    //   binary_propose_token0         tx 0xa2f1ead9…c30b, 11 proposes in one tx
    //   neg_risk_incremental_propose  tx 0x848cbecb…8c6f, log 604
    //   tie_propose                   tx 0xb167b20b…14c0, log 416
    //   dispute_first / dispute_second  tx 0x6ea273f2…692c / 0xa183c19d…8565
    //   atomic_price_1 / atomic_price_5 tx 0x06e4e937…f70d / 0x2faab97a…6f64

    pub(crate) const V3_REQUESTER: &str = "0x53703dd6129d723066b6362510e5ae2fecd48218";

    pub(crate) fn v3_logs(name: &str) -> Vec<RpcLog> {
        let mut all: std::collections::HashMap<String, Vec<RpcLog>> =
            serde_json::from_str(include_str!("testdata/v3_requests.json")).unwrap();
        all.remove(name).expect("fixture name")
    }

    fn decode_v3(raw: &RpcLog) -> UmaEvent {
        let requester = decode_fixed::<20>(V3_REQUESTER, "requester").unwrap();
        decode_signal_log_with(
            raw,
            1,
            &DecodeOptions {
                allowed_emitters: &[],
                require_market_id: true,
                v3_requesters: &[requester],
            },
        )
        .unwrap()
    }

    #[test]
    fn v3_binary_proposes_take_the_market_id_from_integration_id() {
        let logs = v3_logs("binary_propose_token0");
        assert_eq!(logs.len(), 11);
        // (log index, Gamma market id) for the first three of the batch.
        let expected = [(497, 7_554_418), (507, 7_554_415), (517, 7_551_170)];
        for (raw, (log_index, market_id)) in logs.iter().zip(expected) {
            let event = decode_v3(raw);
            assert_eq!(event.kind(), EventKind::Propose);
            assert_eq!(event.chain().log_index, log_index);
            assert_eq!(event.route(), Route::V3(V3Shape::Binary));
            assert_eq!(event.market_id(), market_id);
            assert_eq!(event.request().expires_at_unix, 1_796_355_970);
        }
        // Every log of the batch decodes, each to its own market.
        let mut ids: Vec<u64> = logs.iter().map(|raw| decode_v3(raw).market_id()).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), 11);
    }

    #[test]
    fn v3_incremental_neg_risk_and_tie_and_disputes_decode_as_binary_shape() {
        for (name, market_id) in [
            ("neg_risk_incremental_propose", 7_363_565),
            ("tie_propose", 7_545_901),
            ("dispute_first", 7_492_178),
            ("dispute_second", 7_492_178),
        ] {
            let logs = v3_logs(name);
            assert_eq!(logs.len(), 1, "{name}");
            let event = decode_v3(&logs[0]);
            assert_eq!(event.route(), Route::V3(V3Shape::Binary), "{name}");
            assert_eq!(event.market_id(), market_id, "{name}");
            let dispute = name.starts_with("dispute");
            assert_eq!(event.kind() == EventKind::Dispute, dispute, "{name}");
            // Only a propose carries an expiration.
            assert_eq!(event.request().expires_at_unix == 0, dispute, "{name}");
        }
    }

    /// Atomic Neg Risk: identifier NUMERICAL, JSON `type` 2. Its
    /// `integration_id` (1496120, 1490777) is a Gamma *event* id; the same
    /// numbers are old Gamma *market* ids. It must come out as an event
    /// id, with no market id at all, and with the price as proposed.
    #[test]
    fn v3_atomic_neg_risk_carries_an_event_id_and_no_market_id() {
        for (name, event_id, winner) in [
            ("atomic_price_1", 1_496_120, 1u64),
            ("atomic_price_5", 1_490_777, 5),
        ] {
            let event = decode_v3(&v3_logs(name)[0]);
            assert_eq!(
                event.route(),
                Route::V3(V3Shape::Atomic { event_id }),
                "{name}"
            );
            assert_eq!(event.request().ancillary.market_id, None, "{name}");
            assert_eq!(event.market_id(), 0, "{name}");
            let mut price = [0u8; 32];
            price[16..].copy_from_slice(&(u128::from(winner) * 10u128.pow(18)).to_be_bytes());
            assert_eq!(event.request().proposed_price, price, "{name}");
        }
    }

    /// With no V3 requesters configured (`V3_MODE=off`) nothing changes:
    /// the same logs are still "no market_id".
    #[test]
    fn v3_logs_without_v3_requesters_stay_missing_market_id() {
        for name in ["binary_propose_token0", "atomic_price_1", "dispute_first"] {
            let error = decode_signal_log(&v3_logs(name)[0], 1, &[], true).unwrap_err();
            assert!(
                matches!(error, DecodeError::MissingMarketId { .. }),
                "{name}: {error}"
            );
        }
    }

    /// The JSON is read only for a V3 requester. The same bytes from any
    /// other requester must not yield a market id.
    #[test]
    fn integration_id_is_ignored_for_other_requesters() {
        let mut raw = v3_logs("binary_propose_token0").remove(0);
        raw.topics[1] = topic_address(0x11);
        let requester = decode_fixed::<20>(V3_REQUESTER, "requester").unwrap();
        let error = decode_signal_log_with(
            &raw,
            1,
            &DecodeOptions {
                allowed_emitters: &[],
                require_market_id: true,
                v3_requesters: &[requester],
            },
        )
        .unwrap_err();
        assert!(matches!(error, DecodeError::MissingMarketId { .. }));
    }

    #[test]
    fn v3_rules_need_identifier_type_and_integration_all_three() {
        use super::ancillary::{IDENTIFIER_YES_OR_NO, v3_binary_market_id};
        let good = br#"{"type":1,"title":"t","description":"market_id: 5","integration_id":"7554418","res_data":[[0,"No"],[1,"Yes"]],"product_spec":"","integration":"polymarket"}"#;
        assert_eq!(
            v3_binary_market_id(&IDENTIFIER_YES_OR_NO, good),
            Some(7_554_418)
        );
        let mut numerical = [0_u8; 32];
        numerical[..9].copy_from_slice(b"NUMERICAL");
        assert_eq!(v3_binary_market_id(&numerical, good), None);
        for bad in [
            &br#"{"type":2,"integration_id":"7554418","integration":"polymarket"}"#[..],
            br#"{"type":1,"integration_id":"7554418","integration":"other"}"#,
            br#"{"type":1,"integration_id":"7554418"}"#,
            br#"{"type":1,"integration":"polymarket"}"#,
            br#"{"type":1,"integration_id":"+7554418","integration":"polymarket"}"#,
            br#"{"type":1,"integration_id":"0","integration":"polymarket"}"#,
            br#"{"type":1,"integration_id":"","integration":"polymarket"}"#,
            br#"{"type":1,"integration_id":7554418,"integration":"polymarket"}"#,
            br#"q: title: x, market_id: 7554418"#,
            br#"{"type":1,"integration_id":"7554418","integration":"polymarket""#,
        ] {
            assert_eq!(
                v3_binary_market_id(&IDENTIFIER_YES_OR_NO, bad),
                None,
                "{}",
                String::from_utf8_lossy(bad)
            );
        }
    }

    #[test]
    fn v3_condition_ids_are_told_apart_by_structure_not_by_first_byte() {
        let id = |hex: &str| decode_fixed::<32>(hex, "condition_id").unwrap();
        // Gamma markets 7554418 (binary) and 7363565 (incremental Neg Risk).
        assert!(is_v3_condition_id(&id(
            "0x01d8997255cfd33411933cd6c1c15fd672000000000000000000000000000000"
        )));
        assert!(is_v3_condition_id(&id(
            "0x025ba5c3e0d5da1f38650433e0a7bd9021000b00000000000000000000000100"
        )));
        // Gamma market 1496120, a V2 market (keccak-derived id).
        assert!(!is_v3_condition_id(&id(
            "0x248bd20bcb8c083d4d5802a80130d81a0518009c9155f6124fe0f08fe7b8e496"
        )));
        // A hashed id that merely starts with 0x01 is still V2.
        assert!(!is_v3_condition_id(&id(
            "0x01a50547851bf565603ad7e866d9d2aa2c6c2ee77b2d390e581bf2e8a53b4669"
        )));
        // A position (token) id — outcome byte set — is not a condition id.
        assert!(!is_v3_condition_id(&id(
            "0x01d8997255cfd33411933cd6c1c15fd672000000000000000000000000000001"
        )));
    }

    /// The expiration is read for every propose, V2 included. Synthetic log;
    /// the value is data word 4 (0x6a978df2) of the real Neg Risk propose in
    /// `neg_risk_event_binary_formula_yields_wrong_condition_id`.
    #[test]
    fn v2_propose_carries_its_expiration_and_route() {
        let mut data = vec![0_u8; 6 * 32 + 32 + 32];
        data[64..96].copy_from_slice(&abi_word(192));
        data[128..160].copy_from_slice(&abi_word(1_788_317_170));
        let text = b"q: x, market_id: 42";
        data[192..224].copy_from_slice(&abi_word(text.len() as u64));
        data[224..224 + text.len()].copy_from_slice(text);
        let mut raw = log(TOPIC_PROPOSE_PRICE, false);
        raw.data = format!("0x{}", hex::encode(data));
        let event = decode_signal_log(&raw, 1, &[], true).unwrap();
        assert_eq!(event.route(), Route::V2);
        assert_eq!(event.request().expires_at_unix, 1_788_317_170);
        let dispute = decode_signal_log(&log(TOPIC_DISPUTE_PRICE, true), 1, &[], true).unwrap();
        assert_eq!(dispute.request().expires_at_unix, 0);
    }
}
