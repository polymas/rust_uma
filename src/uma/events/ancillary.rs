use serde::Deserialize;
use sha3::{Digest, Keccak256};

use super::{DecodeError, common::PolymarketAncillary};

/// UMA price identifier of every binary request (V2 and V3 alike),
/// right-padded with zeros to 32 bytes.
pub const IDENTIFIER_YES_OR_NO: [u8; 32] = *b"YES_OR_NO_QUERY\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0";
pub const IDENTIFIER_NUMERICAL: [u8; 32] =
    *b"NUMERICAL\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0";

/// The three fields this service reads from a V3 request's JSON rules.
/// Borrowed and typed: everything else in the blob (title, description up to
/// ~5 KB, res_data) is skipped by serde without being allocated.
///
/// Real shape, identical across all 20402 registrations of 2026-11-27..12-04:
/// `{"type":1,"title":…,"description":…,"integration_id":"7554418",
///   "res_data":[[0,"Under"],[1,"Over"],[0.5,"cancel"]],"product_spec":"",
///   "integration":"polymarket"}`.
#[derive(Deserialize)]
struct V3Rules<'a> {
    #[serde(rename = "type")]
    kind: Option<u64>,
    #[serde(borrow)]
    integration_id: Option<std::borrow::Cow<'a, str>>,
    #[serde(borrow)]
    integration: Option<std::borrow::Cow<'a, str>>,
}

/// Gamma market id of a V3 request, or `None` when the request is not a
/// shape this service maps (see `common::V3Shape`). Only ever called for a
/// requester in `V3_REQUESTERS`.
///
/// All three conditions are needed. `identifier` and `type` together keep
/// atomic Neg Risk out — its `integration_id` is an event id that collides
/// with old market ids. `integration` keeps out any other platform UMA may
/// later serve through the same reporter.
pub fn v3_binary_market_id(identifier: &[u8; 32], raw: &[u8]) -> Option<u64> {
    match v3_target(identifier, raw)? {
        V3Target::Market(id) => Some(id),
        V3Target::Event(_) => None,
    }
}

/// What a V3 request's `integration_id` names.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum V3Target {
    /// `YES_OR_NO_QUERY` + `type` 1: a Gamma **market** id.
    Market(u64),
    /// `NUMERICAL` + `type` 2 (atomic Neg Risk): a Gamma **event** id. Its
    /// number space overlaps old market ids, so it must never be looked up
    /// as a market id.
    Event(u64),
}

/// The identifier and the JSON `type` must agree; any other combination is
/// not a shape this service maps.
pub fn v3_target(identifier: &[u8; 32], raw: &[u8]) -> Option<V3Target> {
    let atomic = if identifier == &IDENTIFIER_YES_OR_NO {
        false
    } else if identifier == &IDENTIFIER_NUMERICAL {
        true
    } else {
        return None;
    };
    let rules: V3Rules<'_> = serde_json::from_slice(raw).ok()?;
    let expected_kind = if atomic { 2 } else { 1 };
    if rules.kind != Some(expected_kind) || rules.integration.as_deref() != Some("polymarket") {
        return None;
    }
    let id = rules.integration_id?;
    // Digits only: `"7554418"`. No sign, no whitespace, no leading '+'
    // (`str::parse::<u64>` would accept the latter).
    if id.is_empty() || !id.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let id: u64 = id.parse().ok().filter(|id| *id != 0)?;
    Some(if atomic {
        V3Target::Event(id)
    } else {
        V3Target::Market(id)
    })
}

pub fn parse_ancillary(raw: &[u8]) -> Result<PolymarketAncillary, DecodeError> {
    let text = std::str::from_utf8(raw).map_err(|_| DecodeError::AncillaryUtf8)?;
    let question_id: [u8; 32] = Keccak256::digest(raw).into();
    Ok(PolymarketAncillary {
        question_id,
        market_id: field_number(text, "market_id"),
    })
}

/// Bounds the value at the first non-digit character instead of the next
/// comma. `market_id` templates are not always comma-terminated — real Neg
/// Risk ancillary data has been observed as `market_id: 907474 res_data: ...`
/// (space, not comma), which would otherwise pull the whole trailing res_data
/// text into the "value" and fail to parse as a number.
fn field_number(text: &str, key: &str) -> Option<u64> {
    let index = find_key(text, key)?;
    let start = value_start(text, index, key);
    let digits: String = text[start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

fn find_key(text: &str, key: &str) -> Option<usize> {
    let needle = format!("{key}:");
    text.match_indices(&needle).find_map(|(index, _)| {
        let boundary = index == 0
            || text.as_bytes()[index - 1].is_ascii_whitespace()
            || text.as_bytes()[index - 1] == b',';
        boundary.then_some(index)
    })
}

fn value_start(text: &str, index: usize, key: &str) -> usize {
    let mut start = index + key.len() + 1;
    while text
        .as_bytes()
        .get(start)
        .is_some_and(u8::is_ascii_whitespace)
    {
        start += 1;
    }
    start
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_polymarket_business_fields() {
        let value = parse_ancillary(b"q: Will it happen? res_data: p1: 0, p2: 1, p3: 0.5, p4: -1, market_id: 42, initializer: 1111111111111111111111111111111111111111").unwrap();
        assert_eq!(value.market_id, Some(42));
    }

    /// Hot-path cost of the one thing V3 adds: `cargo test --release
    /// v3_rules_parse_cost -- --ignored --nocapture`. Measures the largest
    /// real ancillary in the fixtures.
    #[test]
    #[ignore = "timing, run by hand"]
    fn v3_rules_parse_cost() {
        let logs: std::collections::HashMap<String, Vec<crate::uma::events::RpcLog>> =
            serde_json::from_str(include_str!("testdata/v3_requests.json")).unwrap();
        let mut rules: Vec<Vec<u8>> = logs
            .values()
            .flatten()
            .map(|raw| {
                let data = hex::decode(&raw.data[2..]).unwrap();
                let offset = u64::from_be_bytes(data[88..96].try_into().unwrap()) as usize;
                let length =
                    u64::from_be_bytes(data[offset + 24..offset + 32].try_into().unwrap()) as usize;
                data[offset + 32..offset + 32 + length].to_vec()
            })
            .collect();
        rules.sort_by_key(Vec::len);
        for sample in [&rules[0], &rules[rules.len() / 2], &rules[rules.len() - 1]] {
            let rounds = 200_000;
            let started = std::time::Instant::now();
            let mut found = 0;
            for _ in 0..rounds {
                found += v3_binary_market_id(&IDENTIFIER_YES_OR_NO, std::hint::black_box(sample))
                    .is_some() as u32;
            }
            println!(
                "{} bytes: {:?} per parse ({found} hits)",
                sample.len(),
                started.elapsed() / rounds
            );
        }
    }

    #[test]
    fn parses_market_id_when_not_comma_terminated() {
        // Real Neg Risk ancillary shape: market_id is followed by a space and
        // "res_data:", not a comma (Polygon tx
        // 0x96bdaafcd0f9f498f4b76e0f7169c8e28aee2d851b39197f3cee16825a43db6d).
        let value = parse_ancillary(
            b"q: Will it happen? market_id: 907474 res_data: p1: 0, p2: 1, p3: 0.5.",
        )
        .unwrap();
        assert_eq!(value.market_id, Some(907_474));
    }
}
